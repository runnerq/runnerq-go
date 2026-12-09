package runnerq

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/runnerq/runnerq-go/storage"
)

// Database transactions the caller owns. Three things can join one:
//
//   - enqueues: ActivityBuilder.InTx, so a row and the work it starts commit
//     together (a transactional outbox);
//   - signals: SignalActivityTx and SignalActivityByKeyTx, so a state change
//     and the wake-up it causes commit together;
//   - steps: RunTx, whose database writes commit in one transaction with the
//     step's checkpoint, so they happen exactly once.
//
// The first two need a backend implementing storage.TxStorage, RunTx one
// implementing storage.TxStepStorage. The Postgres backend implements both.

// enqueueInTx enqueues a inside tx through the backend behind q, fenced on
// the handler's claim when q is a handler's queue.
func enqueueInTx(ctx context.Context, q activityQueue, tx storage.Tx, a *activity) (*storage.IdempotencyResult, error) {
	queued := activityToQueued(a)
	switch q := q.(type) {
	case *attemptQueue:
		txs, err := txStorageOf(q.backend)
		if err != nil {
			return nil, err
		}
		return txs.EnqueueTxForWorker(ctx, tx, &queued, q.owner, q.worker)
	case *backendQueueAdapter:
		txs, err := txStorageOf(q.backend)
		if err != nil {
			return nil, err
		}
		return txs.EnqueueTx(ctx, tx, &queued)
	case *batchBackendQueueAdapter:
		txs, err := txStorageOf(q.backend)
		if err != nil {
			return nil, err
		}
		return txs.EnqueueTx(ctx, tx, &queued)
	}
	return nil, &WorkerError{Kind: ErrConfiguration, Message: "this queue cannot enqueue inside a caller's transaction"}
}

func txStorageOf(backend storage.Storage) (storage.TxStorage, error) {
	txs, ok := backend.(storage.TxStorage)
	if !ok {
		return nil, &WorkerError{Kind: ErrConfiguration, Message: fmt.Sprintf("backend %T cannot join a caller's transaction (no storage.TxStorage)", backend)}
	}
	return txs, nil
}

// SignalActivityTx is SignalActivity inside a transaction the caller owns:
// the signal is stored, and a parked waiter woken, only if tx commits.
// runnerq never ends tx; roll it back if this fails.
func SignalActivityTx(ctx context.Context, backend storage.Storage, tx storage.Tx, activityID uuid.UUID, name string, payload json.RawMessage) error {
	if name == "" {
		return &WorkerError{Kind: ErrQueue, Message: "signal name must be non-empty"}
	}
	txs, err := txStorageOf(backend)
	if err != nil {
		return err
	}
	sigID := storage.CheckpointID(activityID, "signal", name)
	if err := txs.SignalActivityTx(ctx, tx, activityID, sigID, name, payload); err != nil {
		return signalDeliveryError(err)
	}
	return nil
}

// SignalActivityByKeyTx is SignalActivityByKey inside a transaction the
// caller owns. The key is resolved inside tx too, so it finds an activity
// the same transaction enqueued.
func SignalActivityByKeyTx(ctx context.Context, backend storage.Storage, tx storage.Tx, activityType, idempotencyKey, name string, payload json.RawMessage) error {
	if name == "" {
		return &WorkerError{Kind: ErrQueue, Message: "signal name must be non-empty"}
	}
	if activityType == "" {
		return &WorkerError{Kind: ErrQueue, Message: "activity type must be non-empty"}
	}
	if idempotencyKey == "" {
		return &WorkerError{Kind: ErrQueue, Message: "idempotency key must be non-empty"}
	}
	txs, err := txStorageOf(backend)
	if err != nil {
		return err
	}
	activityID, err := txs.LookupIdempotencyActivityIDTx(ctx, tx, storage.BusinessIdempotencyKey(idempotencyKey, activityType))
	if err != nil {
		return signalDeliveryError(err)
	}
	return SignalActivityTx(ctx, backend, tx, activityID, name, payload)
}

func tracedSignalTx(ctx context.Context, tel *telemetry, backend storage.Storage, tx storage.Tx, activityID uuid.UUID, name string, payload json.RawMessage) error {
	ctx, end := startSpan(ctx, tel.tracerOf(), SpanSignalSend, "", func() []TraceAttribute {
		return []TraceAttribute{{AttrActivityID, activityID.String()}, {AttrSignalName, name}}
	})
	err := SignalActivityTx(ctx, backend, tx, activityID, name, payload)
	if err != nil {
		end(OutcomeError, err)
	} else {
		end(OutcomeSent, nil)
	}
	return err
}

// SignalTx is SignalActivityTx on this client's backend, traced like Signal.
func (c *Client) SignalTx(ctx context.Context, tx storage.Tx, activityID uuid.UUID, name string, payload json.RawMessage) error {
	return tracedSignalTx(ctx, c.tel, c.backend, tx, activityID, name, payload)
}

// SignalByKeyTx is SignalActivityByKeyTx on this client's backend.
func (c *Client) SignalByKeyTx(ctx context.Context, tx storage.Tx, activityType, idempotencyKey, name string, payload json.RawMessage) error {
	return SignalActivityByKeyTx(ctx, c.backend, tx, activityType, idempotencyKey, name, payload)
}

// SignalTx is SignalActivityTx on this engine's backend, traced like Signal.
func (e *WorkerEngine) SignalTx(ctx context.Context, tx storage.Tx, activityID uuid.UUID, name string, payload json.RawMessage) error {
	return tracedSignalTx(ctx, e.tel, e.backend, tx, activityID, name, payload)
}

// SignalByKeyTx is SignalActivityByKeyTx on this engine's backend.
func (e *WorkerEngine) SignalByKeyTx(ctx context.Context, tx storage.Tx, activityType, idempotencyKey, name string, payload json.RawMessage) error {
	return SignalActivityByKeyTx(ctx, e.backend, tx, activityType, idempotencyKey, name, payload)
}

// TxStep is the work of a transactional step (RunTx): database writes
// through tx, and a result to checkpoint.
type TxStep[R any] func(ctx context.Context, tx storage.Tx) (R, error)

// TxOption configures RunTx.
type TxOption func(*txOptions)

type txOptions struct {
	isolation storage.TxIsolation
}

// WithIsolation sets the step transaction's isolation level (default: the
// backend's, read committed for Postgres).
func WithIsolation(level storage.TxIsolation) TxOption {
	return func(o *txOptions) { o.isolation = level }
}

// RunTx runs fn as a checkpointed step inside one database transaction on the
// backend's database, and stores the step's checkpoint in that same
// transaction. fn's writes and the checkpoint commit together, so a retried
// or recovered handler that reaches the step again gets the stored result,
// and fn's writes happen exactly once. Compare Run, where a crash between the
// step and its checkpoint runs the step again.
//
//	order, err := runnerq.RunTx(ctx, "reserve-stock", func(c context.Context, tx storage.Tx) (Order, error) {
//	    return inventory.Reserve(c, postgres.PgxTx(tx), orderID)
//	})
//
// fn must do its work only through tx: it is not the place for HTTP calls or
// other side effects, which a rollback would not undo. It may run more than
// once within one call, each time in a fresh transaction, when Postgres
// aborts it for a serialization failure or deadlock.
//
// Outcomes:
//
//   - success: the writes and the checkpoint commit; the result is returned
//     now and by later attempts.
//   - NonRetryError: the writes roll back and the failure is stored, so later
//     attempts return it without running fn.
//   - retryable error: the writes roll back and nothing is stored; fn runs
//     again next attempt.
//   - lost claim: the writes roll back and an ErrClaimLost storage error is
//     returned, so a superseded execution never commits.
//
// The tables fn writes must live in the backend's database. R must
// round-trip through encoding/json. Step names share Run's namespace: they
// must be stable across retries and unique within the handler. RunTx needs a
// handler run by an engine; in a hand-built ActivityContext it fails.
//
// On Go 1.27 and later, ctx.RunTx(name, fn) is the same call as a method.
func RunTx[R any](c ActivityContext, name string, fn TxStep[R], opts ...TxOption) (R, error) {
	var zero R
	if name == "" {
		return zero, NewNonRetryError("RunTx requires a non-empty step name")
	}
	if fn == nil {
		return zero, NewNonRetryError(fmt.Sprintf("step %q: RunTx requires a function", name))
	}
	q, ok := c.queue.(*attemptQueue)
	if !ok {
		return zero, NewNonRetryError(fmt.Sprintf("step %q: RunTx needs a handler run by an engine", name))
	}
	steps, ok := q.backend.(storage.TxStepStorage)
	if !ok {
		return zero, NewNonRetryError(fmt.Sprintf("step %q: backend %T cannot run transactional steps (no storage.TxStepStorage)", name, q.backend))
	}
	var o txOptions
	for _, opt := range opts {
		opt(&o)
	}

	checkID := c.checkpointID("run", name)
	decode := func(data json.RawMessage) (R, error) {
		var out R
		if err := json.Unmarshal(data, &out); err != nil {
			return zero, NewNonRetryError(fmt.Sprintf("step %q: stored result does not decode into %T: %v", name, out, err))
		}
		return out, nil
	}
	replay := func(stored *activityResult) (R, error) {
		if stored.State == ResultOk {
			return decode(stored.Data)
		}
		var failure struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(stored.Data, &failure)
		return zero, NewNonRetryError(failure.Error)
	}

	if stored, err := q.GetResult(c.Ctx, checkID); err != nil {
		return zero, err
	} else if stored != nil {
		return replay(stored)
	}

	stepCtx, end := c.span(SpanStep, func() []TraceAttribute {
		return []TraceAttribute{{AttrActivityID, c.ActivityID.String()}, {AttrStepName, name}}
	})
	result, replayed, err := steps.RunStepTx(stepCtx, q.owner, q.worker, checkID, "run:"+name, o.isolation,
		func(ctx context.Context, tx storage.Tx) (json.RawMessage, error) {
			out, err := fn(ctx, tx)
			if err != nil {
				return nil, err
			}
			data, err := json.Marshal(out)
			if err != nil {
				// Nothing has committed, so this rolls back like any failure.
				return nil, NewNonRetryError(fmt.Sprintf("step %q: cannot encode %T result: %v", name, out, err))
			}
			return data, nil
		})
	if err != nil {
		end(OutcomeError, err)
		if _, isStorage := storage.IsStorageError(err); !isStorage && !retryableError(err) {
			// Checkpoint a permanent failure so a retry of the handler (for
			// another reason) doesn't run the step again.
			failureJSON, _ := json.Marshal(map[string]string{"error": err.Error()})
			if serr := q.StoreResult(c.Ctx, checkID, c.ActivityID, activityResult{Data: failureJSON, State: ResultErr}, "run:"+name); serr != nil {
				return zero, serr
			}
		}
		return zero, err
	}
	end(OutcomeOk, nil)
	if replayed {
		return replay(&activityResult{Data: result.Data, State: ResultState(result.State)})
	}
	return decode(result.Data)
}
