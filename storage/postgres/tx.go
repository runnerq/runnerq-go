package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/runnerq/runnerq-go/storage"
)

// Transactions the caller owns (storage.TxStorage) and transactional steps
// (storage.TxStepStorage).
//
// A write that joins the caller's transaction cannot report after commit, as
// every other path here does (see signals.go): runnerq never sees the commit.
// So it queues pg_notify inside the transaction instead. Postgres delivers
// the notification only if the transaction commits, and drops it on
// rollback, so a woken worker always finds the row. The cost is the one
// signals.go avoids on hot paths: a NOTIFY-carrying commit takes a global
// lock. It applies only to transactions that opted in, and only once per
// channel and payload, which Postgres folds within a transaction.

const txDriver = "postgres"

// callerTx is a pgx.Tx handed to runnerq; Tx makes one.
type callerTx struct{ tx pgx.Tx }

func (callerTx) Driver() string { return txDriver }

// Tx wraps a pgx transaction so runnerq writes join it:
//
//	tx, _ := pool.Begin(ctx)
//	defer tx.Rollback(ctx)
//	// ... write the order ...
//	_, err := runnerq.Activity[ShipOrder](client).Payload(p).InTx(postgres.Tx(tx)).Execute(ctx)
//	// ... then tx.Commit(ctx): the order and its activity commit together.
//
// The transaction must be on the database this backend uses. runnerq never
// commits, rolls back or retries it.
func Tx(tx pgx.Tx) storage.Tx {
	return callerTx{tx: tx}
}

// PgxTx returns the pgx transaction inside a storage.Tx: one made by Tx, or
// the one a transactional step (runnerq.RunTx) is given. It returns nil for a
// Tx of another backend.
func PgxTx(tx storage.Tx) pgx.Tx {
	if c, ok := tx.(callerTx); ok {
		return c.tx
	}
	return nil
}

func unwrapTx(tx storage.Tx) (pgx.Tx, error) {
	if tx == nil {
		return nil, storage.NewConfigurationError("transaction is nil")
	}
	c, ok := tx.(callerTx)
	if !ok || c.tx == nil {
		return nil, storage.NewConfigurationError(fmt.Sprintf("transaction for driver %q cannot be used with the postgres backend; wrap a pgx.Tx with postgres.Tx", tx.Driver()))
	}
	return c.tx, nil
}

func (b *PostgresBackend) notifyWorkStmt() stmt {
	return stmt{`SELECT pg_notify($1, '')`, []any{b.workChannel()}, "Failed to queue work notification"}
}

func (b *PostgresBackend) notifyResultStmt(id uuid.UUID) stmt {
	return stmt{`SELECT pg_notify($1, $2)`, []any{b.resultChannel(), id.String()}, "Failed to queue result notification"}
}

// runnableNow mirrors signalEnqueued: future-scheduled rows are found by the
// dequeuers' periodic probes, so they need no wake-up.
func runnableNow(a *storage.QueuedActivity) bool {
	return a.ScheduledAt == nil || !a.ScheduledAt.After(time.Now().UTC())
}

func (b *PostgresBackend) EnqueueTx(ctx context.Context, tx storage.Tx, a *storage.QueuedActivity) (*storage.IdempotencyResult, error) {
	return b.enqueueInCallerTx(ctx, tx, a, nil)
}

func (b *PostgresBackend) EnqueueTxForWorker(ctx context.Context, tx storage.Tx, a *storage.QueuedActivity, ownerID uuid.UUID, workerID string) (*storage.IdempotencyResult, error) {
	return b.enqueueInCallerTx(ctx, tx, a, &spawnFence{owner: ownerID, worker: workerID})
}

func (b *PostgresBackend) enqueueInCallerTx(ctx context.Context, wrapped storage.Tx, a *storage.QueuedActivity, fence *spawnFence) (*storage.IdempotencyResult, error) {
	tx, err := unwrapTx(wrapped)
	if err != nil {
		return nil, err
	}
	if a == nil {
		return nil, storage.NewConfigurationError("activity is nil")
	}

	if a.IdempotencyKey == nil {
		if err := b.verifySpawnFenceTx(ctx, tx, fence); err != nil {
			return nil, err
		}
		stmts, err := b.enqueueStmts(a)
		if err != nil {
			return nil, err
		}
		if runnableNow(a) {
			stmts = append(stmts, b.notifyWorkStmt())
		}
		return nil, execAll(ctx, tx, stmts...)
	}

	// The same attempts as enqueueIdempotent, all in the caller's
	// transaction: a vanished key row leaves it usable, so retrying in it is
	// safe.
	const maxAttempts = 3
	for range maxAttempts {
		out, err := b.enqueueIdempotentTx(ctx, tx, a, a.IdempotencyKey.Key, a.IdempotencyKey.Behavior, fence)
		if err != nil {
			return nil, err
		}
		if !out.done {
			continue
		}
		if out.enqueued != nil && runnableNow(out.enqueued) {
			if err := execAll(ctx, tx, b.notifyWorkStmt()); err != nil {
				return nil, err
			}
		}
		return out.existing, nil
	}
	return nil, storage.NewInternalError(fmt.Sprintf("Failed to resolve idempotency key '%s' after %d attempts", a.IdempotencyKey.Key, maxAttempts))
}

func (b *PostgresBackend) SignalActivityTx(ctx context.Context, wrapped storage.Tx, activityID, signalID uuid.UUID, name string, payload json.RawMessage) error {
	tx, err := unwrapTx(wrapped)
	if err != nil {
		return err
	}
	woke, err := b.signalActivityTx(ctx, tx, activityID, signalID, name, payload, "")
	if err != nil {
		return err
	}
	stmts := []stmt{b.notifyResultStmt(signalID)}
	if woke {
		stmts = append(stmts, b.notifyWorkStmt())
	}
	return execAll(ctx, tx, stmts...)
}

func (b *PostgresBackend) LookupIdempotencyActivityIDTx(ctx context.Context, wrapped storage.Tx, idempotencyKey string) (uuid.UUID, error) {
	tx, err := unwrapTx(wrapped)
	if err != nil {
		return uuid.Nil, err
	}
	return b.lookupIdempotencyActivityID(ctx, tx, idempotencyKey)
}

// txConflictAttempts bounds how often a transactional step is re-run in a
// fresh transaction after a serialization failure or deadlock. Past it the
// error goes back to the handler, whose own retry policy applies.
const txConflictAttempts = 5

func pgxIsolation(level storage.TxIsolation) (pgx.TxIsoLevel, error) {
	switch level {
	case "", storage.TxReadCommitted:
		return pgx.ReadCommitted, nil
	case storage.TxRepeatableRead:
		return pgx.RepeatableRead, nil
	case storage.TxSerializable:
		return pgx.Serializable, nil
	}
	return "", storage.NewConfigurationError(fmt.Sprintf("unknown transaction isolation level %q", level))
}

// isTxConflict reports a serialization failure or deadlock: the transaction
// was aborted only because of concurrent ones, so a fresh one may succeed.
func isTxConflict(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

func (b *PostgresBackend) RunStepTx(ctx context.Context, owner uuid.UUID, workerID string, checkpointID uuid.UUID, step string, isolation storage.TxIsolation, fn storage.TxStep) (*storage.ActivityResult, bool, error) {
	if fn == nil {
		return nil, false, storage.NewConfigurationError("transactional step function is nil")
	}
	iso, err := pgxIsolation(isolation)
	if err != nil {
		return nil, false, err
	}
	for attempt := 1; ; attempt++ {
		result, replayed, err := b.runStepTxOnce(ctx, owner, workerID, checkpointID, step, iso, fn)
		if err == nil || !isTxConflict(err) || attempt >= txConflictAttempts || ctx.Err() != nil {
			return result, replayed, err
		}
		select {
		case <-ctx.Done():
			return nil, false, err
		case <-time.After(time.Duration(attempt) * 10 * time.Millisecond):
		}
	}
}

func (b *PostgresBackend) runStepTxOnce(ctx context.Context, owner uuid.UUID, workerID string, checkpointID uuid.UUID, step string, iso pgx.TxIsoLevel, fn storage.TxStep) (*storage.ActivityResult, bool, error) {
	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: iso})
	if err != nil {
		return nil, false, databaseError(err, "failed to begin transactional step")
	}
	defer tx.Rollback(ctx)

	data, err := fn(ctx, callerTx{tx: tx})
	if err != nil {
		return nil, false, err
	}

	// The claim check comes after fn, so the activity row is not locked while
	// fn runs (heartbeats and operator commands would queue behind it). Held
	// FOR UPDATE until commit, it still decides the race: a reaper or a new
	// owner must wait for this transaction, so a superseded execution never
	// commits its writes.
	var claimed int
	err = tx.QueryRow(ctx, `SELECT 1 FROM runnerq_activities
		WHERE id = $1 AND queue_name = $2 AND status = 'processing' AND current_worker_id = $3
		FOR UPDATE`, owner, b.queueName, workerID).Scan(&claimed)
	if err == pgx.ErrNoRows {
		return nil, false, claimLost(owner)
	}
	if err != nil {
		return nil, false, databaseError(err, "failed to verify transactional step ownership")
	}

	tag, err := tx.Exec(ctx, `INSERT INTO runnerq_results
		(activity_id, queue_name, state, data, created_at, owner_activity_id, step, serialization)
		VALUES ($1, $2, 'Ok', $3, NOW(), $4, NULLIF($5, ''), $6)
		ON CONFLICT (activity_id) DO NOTHING`,
		checkpointID, b.queueName, data, owner, step, storage.SerializationJSON)
	if err != nil {
		return nil, false, databaseError(err, "failed to store transactional step checkpoint")
	}
	if tag.RowsAffected() == 0 {
		// Already checkpointed: discard this run's writes and replay. Only a
		// handler running the same step twice at once can get here, since the
		// claim admits one execution.
		var stateStr string
		var stored json.RawMessage
		if err := tx.QueryRow(ctx, `SELECT state, data FROM runnerq_results WHERE activity_id = $1 AND queue_name = $2`,
			checkpointID, b.queueName).Scan(&stateStr, &stored); err != nil {
			return nil, false, databaseError(err, "failed to read existing transactional step checkpoint")
		}
		state := storage.ResultOk
		if stateStr != "Ok" {
			state = storage.ResultErr
		}
		return &storage.ActivityResult{Data: stored, State: state}, true, nil
	}
	if err := execAll(ctx, tx, b.wakeStmt(checkpointID)); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, databaseError(err, "failed to commit transactional step")
	}
	b.signalResult(checkpointID)
	b.signalWork()
	return &storage.ActivityResult{Data: data, State: storage.ResultOk}, false, nil
}

var (
	_ storage.TxStorage     = (*PostgresBackend)(nil)
	_ storage.TxStepStorage = (*PostgresBackend)(nil)
)
