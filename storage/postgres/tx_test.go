package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/runnerq/runnerq-go/storage"
)

// appTable creates an application table in the backend's database for one
// test, standing in for the caller's own data.
func appTable(t *testing.T, b *PostgresBackend) string {
	t.Helper()
	name := "app_" + strings.ReplaceAll(uuid.New().String(), "-", "")[:16]
	if _, err := b.pool.Exec(context.Background(), fmt.Sprintf(`CREATE TABLE %s (id text PRIMARY KEY)`, name)); err != nil {
		t.Fatalf("create app table: %v", err)
	}
	t.Cleanup(func() { _, _ = b.pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+name) })
	return name
}

func appRows(t *testing.T, b *PostgresBackend, table string) int {
	t.Helper()
	var n int
	if err := b.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count app rows: %v", err)
	}
	return n
}

func activityRows(t *testing.T, b *PostgresBackend, id uuid.UUID) int {
	t.Helper()
	var n int
	if err := b.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM runnerq_activities WHERE id = $1 AND queue_name = $2`, id, b.queueName).Scan(&n); err != nil {
		t.Fatalf("count activities: %v", err)
	}
	return n
}

// claimOne enqueues an activity and claims it as workerID.
func claimOne(t *testing.T, b *PostgresBackend, workerID string) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	a := testActivity(3)
	if err := b.Enqueue(ctx, a); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	got, err := b.Dequeue(ctx, workerID, time.Second, nil, nil)
	if err != nil || got == nil || got.ID != a.ID {
		t.Fatalf("claim: %v %v", got, err)
	}
	return a.ID
}

func isStorageKind(err error, kind storage.StorageErrorKind) bool {
	se, ok := storage.IsStorageError(err)
	return ok && se.Kind == kind
}

func TestEnqueueTxCommitsAndRollsBackWithCaller(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()

	for _, commit := range []bool{true, false} {
		tx, err := b.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		a := testActivity(3)
		if existing, err := b.EnqueueTx(ctx, Tx(tx), &a); err != nil || existing != nil {
			t.Fatalf("EnqueueTx: %v %v", existing, err)
		}
		if n := activityRows(t, b, a.ID); n != 0 {
			t.Fatalf("activity visible before commit: %d rows", n)
		}
		want := 0
		if commit {
			want = 1
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		if n := activityRows(t, b, a.ID); n != want {
			t.Fatalf("commit=%t: %d activity rows, want %d", commit, n, want)
		}
	}
}

func TestEnqueueTxIdempotencyRules(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	key := "order-" + uuid.NewString()

	first := testActivity(3)
	first.IdempotencyKey = &storage.IdempotencyKeyConfig{Key: key, Behavior: storage.BehaviorNoReuse}

	// A key claimed in a rolled-back transaction is free again.
	tx, _ := b.pool.Begin(ctx)
	if _, err := b.EnqueueTx(ctx, Tx(tx), &first); err != nil {
		t.Fatalf("EnqueueTx: %v", err)
	}
	_ = tx.Rollback(ctx)
	if _, err := b.EnqueueIdempotent(ctx, &first); err != nil {
		t.Fatalf("key still claimed after rollback: %v", err)
	}

	// ReturnExisting inside a transaction returns the owner without aborting it.
	tx, _ = b.pool.Begin(ctx)
	defer tx.Rollback(ctx)
	again := testActivity(3)
	again.IdempotencyKey = &storage.IdempotencyKeyConfig{Key: key, Behavior: storage.BehaviorReturnExisting}
	existing, err := b.EnqueueTx(ctx, Tx(tx), &again)
	if err != nil || existing == nil || existing.ExistingID != first.ID {
		t.Fatalf("ReturnExisting = %+v %v, want %s", existing, err, first.ID)
	}
	if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
		t.Fatalf("transaction unusable after ReturnExisting: %v", err)
	}

	// NoReuse fails as it does outside a transaction.
	dup := testActivity(3)
	dup.IdempotencyKey = &storage.IdempotencyKeyConfig{Key: key, Behavior: storage.BehaviorNoReuse}
	if _, err := b.EnqueueTx(ctx, Tx(tx), &dup); !isStorageKind(err, storage.ErrDuplicateActivity) {
		t.Fatalf("NoReuse in tx = %v, want duplicate", err)
	}
}

func TestEnqueueTxWakesBlockedDequeueOnCommit(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	a := testActivity(3)

	claimed := make(chan time.Time, 1)
	go func() {
		got, err := b.Dequeue(ctx, "waiter", 10*time.Second, nil, nil)
		if err == nil && got != nil && got.ID == a.ID {
			claimed <- time.Now()
		}
		close(claimed)
	}()
	time.Sleep(300 * time.Millisecond) // let the dequeue block

	tx, _ := b.pool.Begin(ctx)
	if _, err := b.EnqueueTx(ctx, Tx(tx), &a); err != nil {
		t.Fatal(err)
	}
	committed := time.Now()
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	at, ok := <-claimed
	if !ok {
		t.Fatal("blocked dequeue never claimed the activity")
	}
	// The fallback probe runs every 2s; a notification wakes it far sooner.
	if waited := at.Sub(committed); waited > 1500*time.Millisecond {
		t.Fatalf("claimed %v after commit; the in-transaction notification did not wake the dequeue", waited)
	}
}

func TestEnqueueTxForWorkerIsFenced(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	owner := claimOne(t, b, "w1")

	tx, _ := b.pool.Begin(ctx)
	defer tx.Rollback(ctx)
	child := testActivity(3)
	child.ParentActivityID, child.RootActivityID, child.Depth = &owner, owner, 1
	if _, err := b.EnqueueTxForWorker(ctx, Tx(tx), &child, owner, "w2"); !isStorageKind(err, storage.ErrClaimLost) {
		t.Fatalf("stale worker spawn = %v, want claim lost", err)
	}

	tx2, _ := b.pool.Begin(ctx)
	if _, err := b.EnqueueTxForWorker(ctx, Tx(tx2), &child, owner, "w1"); err != nil {
		t.Fatalf("owner spawn: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if n := activityRows(t, b, child.ID); n != 1 {
		t.Fatalf("child rows = %d, want 1", n)
	}
}

func TestSignalActivityTxDeliversOnlyOnCommit(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	a := testActivity(3)
	if err := b.Enqueue(ctx, a); err != nil {
		t.Fatal(err)
	}
	sigID := storage.CheckpointID(a.ID, "signal", "approve")

	tx, _ := b.pool.Begin(ctx)
	if err := b.SignalActivityTx(ctx, Tx(tx), a.ID, sigID, "approve", json.RawMessage(`{"ok":false}`)); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	if res, err := b.GetResult(ctx, sigID); err != nil || res != nil {
		t.Fatalf("rolled-back signal stored: %v %v", res, err)
	}

	tx, _ = b.pool.Begin(ctx)
	if err := b.SignalActivityTx(ctx, Tx(tx), a.ID, sigID, "approve", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := b.GetResult(ctx, sigID)
	if err != nil || res == nil || string(res.Data) != `{"ok": true}` {
		t.Fatalf("committed signal = %+v %v", res, err)
	}

	tx, _ = b.pool.Begin(ctx)
	defer tx.Rollback(ctx)
	if err := b.SignalActivityTx(ctx, Tx(tx), uuid.New(), sigID, "approve", nil); !isStorageKind(err, storage.ErrNotFound) {
		t.Fatalf("signal to a missing activity = %v, want not found", err)
	}
}

func TestLookupIdempotencyActivityIDTxSeesOwnClaim(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	key := "order-" + uuid.NewString()
	a := testActivity(3)
	a.IdempotencyKey = &storage.IdempotencyKeyConfig{Key: key, Behavior: storage.BehaviorNoReuse}

	tx, _ := b.pool.Begin(ctx)
	defer tx.Rollback(ctx)
	if _, err := b.EnqueueTx(ctx, Tx(tx), &a); err != nil {
		t.Fatal(err)
	}
	if id, err := b.LookupIdempotencyActivityIDTx(ctx, Tx(tx), key); err != nil || id != a.ID {
		t.Fatalf("lookup in tx = %s %v, want %s", id, err, a.ID)
	}
	if _, err := b.LookupIdempotencyActivityID(ctx, key); !isStorageKind(err, storage.ErrNotFound) {
		t.Fatalf("lookup outside tx before commit = %v, want not found", err)
	}
}

type otherTx struct{}

func (otherTx) Driver() string { return "other" }

func TestTxOfAnotherDriverIsRefused(t *testing.T) {
	b := testBackend(t)
	a := testActivity(3)
	if _, err := b.EnqueueTx(context.Background(), otherTx{}, &a); !isStorageKind(err, storage.ErrConfiguration) {
		t.Fatalf("foreign tx = %v, want configuration error", err)
	}
	if _, err := b.EnqueueTx(context.Background(), nil, &a); !isStorageKind(err, storage.ErrConfiguration) {
		t.Fatalf("nil tx = %v, want configuration error", err)
	}
	if PgxTx(otherTx{}) != nil {
		t.Fatal("PgxTx unwrapped a foreign transaction")
	}
}

func insertStep(table, id string, calls *atomic.Int32) storage.TxStep {
	return func(ctx context.Context, tx storage.Tx) (json.RawMessage, error) {
		calls.Add(1)
		if _, err := PgxTx(tx).Exec(ctx, "INSERT INTO "+table+" (id) VALUES ($1)", id); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"id":"` + id + `"}`), nil
	}
}

func TestRunStepTxCommitsWritesWithCheckpoint(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	table := appTable(t, b)
	owner := claimOne(t, b, "w1")
	checkID := storage.CheckpointID(owner, "run", "insert")
	var calls atomic.Int32

	res, replayed, err := b.RunStepTx(ctx, owner, "w1", checkID, "run:insert", "", insertStep(table, "a", &calls))
	if err != nil || replayed || string(res.Data) != `{"id":"a"}` {
		t.Fatalf("RunStepTx = %+v %t %v", res, replayed, err)
	}
	if n := appRows(t, b, table); n != 1 {
		t.Fatalf("app rows = %d, want 1", n)
	}
	stored, err := b.GetResult(ctx, checkID)
	if err != nil || stored == nil || stored.State != storage.ResultOk {
		t.Fatalf("checkpoint = %+v %v", stored, err)
	}

	// A second run finds the checkpoint and discards its own writes.
	res, replayed, err = b.RunStepTx(ctx, owner, "w1", checkID, "run:insert", "", insertStep(table, "b", &calls))
	if err != nil || !replayed || string(res.Data) != `{"id": "a"}` {
		t.Fatalf("second RunStepTx = %s %t %v, want replay of a", res.Data, replayed, err)
	}
	if n := appRows(t, b, table); n != 1 {
		t.Fatalf("app rows after replay = %d, want 1", n)
	}
}

func TestRunStepTxRollsBackOnErrorAndLostClaim(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	table := appTable(t, b)
	owner := claimOne(t, b, "w1")
	checkID := storage.CheckpointID(owner, "run", "insert")
	var calls atomic.Int32

	boom := errors.New("boom")
	_, _, err := b.RunStepTx(ctx, owner, "w1", checkID, "run:insert", "", func(ctx context.Context, tx storage.Tx) (json.RawMessage, error) {
		if _, err := insertStep(table, "a", &calls)(ctx, tx); err != nil {
			return nil, err
		}
		return nil, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("fn error = %v, want it returned unchanged", err)
	}

	_, _, err = b.RunStepTx(ctx, owner, "stale-worker", checkID, "run:insert", "", insertStep(table, "b", &calls))
	if !isStorageKind(err, storage.ErrClaimLost) {
		t.Fatalf("stale worker = %v, want claim lost", err)
	}

	if n := appRows(t, b, table); n != 0 {
		t.Fatalf("app rows = %d, want 0: failed steps must roll back", n)
	}
	if stored, err := b.GetResult(ctx, checkID); err != nil || stored != nil {
		t.Fatalf("checkpoint after failures = %+v %v, want none", stored, err)
	}
}

func TestRunStepTxRetriesSerializationFailures(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	table := appTable(t, b)
	owner := claimOne(t, b, "w1")
	checkID := storage.CheckpointID(owner, "run", "insert")
	var calls atomic.Int32

	res, _, err := b.RunStepTx(ctx, owner, "w1", checkID, "run:insert", storage.TxSerializable, func(ctx context.Context, tx storage.Tx) (json.RawMessage, error) {
		out, err := insertStep(table, "a", &calls)(ctx, tx)
		if err == nil && calls.Load() == 1 {
			return nil, fmt.Errorf("first attempt: %w", &pgconn.PgError{Code: "40001", Message: "could not serialize access"})
		}
		return out, err
	})
	if err != nil || string(res.Data) != `{"id":"a"}` {
		t.Fatalf("RunStepTx = %+v %v", res, err)
	}
	if calls.Load() != 2 || appRows(t, b, table) != 1 {
		t.Fatalf("calls = %d rows = %d, want 2 and 1", calls.Load(), appRows(t, b, table))
	}

	if _, _, err := b.RunStepTx(ctx, owner, "w1", uuid.New(), "run:x", "chaotic", insertStep(table, "c", &calls)); !isStorageKind(err, storage.ErrConfiguration) {
		t.Fatalf("unknown isolation = %v, want configuration error", err)
	}
}

// fn runs before the claim check, so the activity row is not locked while it
// works: heartbeats keep renewing the claim during a long step.
func TestRunStepTxDoesNotBlockHeartbeatsWhileFnRuns(t *testing.T) {
	b := testBackend(t)
	ctx := context.Background()
	owner := claimOne(t, b, "w1")
	checkID := storage.CheckpointID(owner, "run", "slow")

	inside := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, _, err := b.RunStepTx(ctx, owner, "w1", checkID, "run:slow", "", func(ctx context.Context, tx storage.Tx) (json.RawMessage, error) {
			close(inside)
			<-release
			return json.RawMessage(`{}`), nil
		})
		done <- err
	}()
	<-inside

	renewCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	owned, err := b.ExtendLeaseForWorker(renewCtx, owner, "w1", time.Minute)
	cancel()
	close(release)
	if err != nil || !owned {
		t.Fatalf("heartbeat during the step = %t %v, want renewed without waiting", owned, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
