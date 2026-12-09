package runnerq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/runnerq/runnerq-go/storage"
	"github.com/runnerq/runnerq-go/storage/postgres"
)

// txApp is the application side of these tests: its own pool on the
// backend's database, and a table of its own.
type txApp struct {
	pool  *pgxpool.Pool
	table string
}

func newTxApp(t *testing.T) *txApp {
	t.Helper()
	dsn := os.Getenv("RUNNERQ_TEST_DSN")
	if dsn == "" {
		t.Skip("RUNNERQ_TEST_DSN not set; skipping integration test")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("app pool: %v", err)
	}
	t.Cleanup(pool.Close)
	table := "app_" + strings.ReplaceAll(uuid.New().String(), "-", "")[:16]
	if _, err := pool.Exec(context.Background(), fmt.Sprintf(`CREATE TABLE %s (id text PRIMARY KEY)`, table)); err != nil {
		t.Fatalf("create app table: %v", err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
	return &txApp{pool: pool, table: table}
}

func (a *txApp) rows(t *testing.T) int {
	t.Helper()
	var n int
	if err := a.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+a.table).Scan(&n); err != nil {
		t.Fatalf("count app rows: %v", err)
	}
	return n
}

func (a *txApp) insert(ctx context.Context, tx storage.Tx, id string) error {
	_, err := postgres.PgxTx(tx).Exec(ctx, "INSERT INTO "+a.table+" (id) VALUES ($1)", id)
	return err
}

// An activity enqueued in the caller's transaction runs only once that
// transaction commits, and never if it rolls back.
func TestInTxEnqueueFollowsCallerTransaction(t *testing.T) {
	app := newTxApp(t)
	var runs atomic.Int32
	rig := newStepsRig(t, func(e *WorkerEngine) {
		e.RegisterActivityWithName("ship", &funcHandler{fn: func(_ ActivityContext, p json.RawMessage) (json.RawMessage, error) {
			runs.Add(1)
			return p, nil
		}})
	})
	client := rig.engine.Client()
	ctx := context.Background()

	tx, err := app.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO "+app.table+" (id) VALUES ('order-1')"); err != nil {
		t.Fatal(err)
	}
	fut, err := client.ActivityNamed("ship").Payload(json.RawMessage(`{"order":"order-1"}`)).InTx(postgres.Tx(tx)).Execute(ctx)
	if err != nil {
		t.Fatalf("InTx execute: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	if runs.Load() != 0 {
		t.Fatal("activity ran before the caller committed")
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if res := rig.await(t, fut.activityID, 15*time.Second); res.State != storage.ResultOk || string(res.Data) != `{"order": "order-1"}` {
		t.Fatalf("result = %v %s", res.State, res.Data)
	}

	tx, _ = app.pool.Begin(ctx)
	rolledBack, err := client.ActivityNamed("ship").Payload(json.RawMessage(`{}`)).
		IdempotencyKeyOption("order-2", NoReuse).InTx(postgres.Tx(tx)).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	if _, err := client.Get(ctx, rolledBack.activityID); !IsActivityNotFound(err) {
		t.Fatalf("rolled-back activity = %v, want not found", err)
	}
	// The rolled-back transaction released its key.
	if _, err := client.ActivityNamed("ship").Payload(json.RawMessage(`{}`)).IdempotencyKeyOption("order-2", NoReuse).Execute(ctx); err != nil {
		t.Fatalf("key still taken after rollback: %v", err)
	}
	if runs.Load() > 2 {
		t.Fatalf("runs = %d", runs.Load())
	}
}

// A signal sent in the caller's transaction reaches the waiter only on
// commit, and a key the same transaction claimed can be signalled in it.
func TestSignalTxFollowsCallerTransaction(t *testing.T) {
	app := newTxApp(t)
	rig := newStepsRig(t, func(e *WorkerEngine) {
		e.RegisterActivityWithName("approval", &funcHandler{fn: func(ctx ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
			return ctx.WaitForSignal("approve", 30*time.Second)
		}})
	})
	client := rig.engine.Client()
	ctx := context.Background()

	fut, err := client.ActivityNamed("approval").Payload(json.RawMessage(`{}`)).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := app.pool.Begin(ctx)
	if err := client.SignalTx(ctx, postgres.Tx(tx), fut.activityID, "approve", json.RawMessage(`"rolled back"`)); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	time.Sleep(500 * time.Millisecond)
	if res, _ := rig.backend.GetResult(ctx, fut.activityID); res != nil {
		t.Fatalf("activity finished on a rolled-back signal: %s", res.Data)
	}
	tx, _ = app.pool.Begin(ctx)
	if err := client.SignalTx(ctx, postgres.Tx(tx), fut.activityID, "approve", json.RawMessage(`"committed"`)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if res := rig.await(t, fut.activityID, 15*time.Second); string(res.Data) != `"committed"` {
		t.Fatalf("result = %s, want the committed signal", res.Data)
	}

	// Enqueue and signal by key in one transaction.
	tx, _ = app.pool.Begin(ctx)
	keyed, err := client.ActivityNamed("approval").Payload(json.RawMessage(`{}`)).
		IdempotencyKeyOption("approval-7", NoReuse).InTx(postgres.Tx(tx)).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.SignalByKeyTx(ctx, postgres.Tx(tx), "approval", "approval-7", "approve", json.RawMessage(`"same tx"`)); err != nil {
		t.Fatalf("signal by a key claimed in the same tx: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if res := rig.await(t, keyed.activityID, 15*time.Second); string(res.Data) != `"same tx"` {
		t.Fatalf("result = %s", res.Data)
	}
}

// A transactional step's writes happen exactly once across handler retries.
func TestRunTxWritesOnceAcrossRetries(t *testing.T) {
	app := newTxApp(t)
	var calls atomic.Int32
	rig := newStepsRig(t, func(e *WorkerEngine) {
		e.RegisterActivityWithName("order", &funcHandler{fn: func(ctx ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
			id, err := RunTx(ctx, "insert", func(c context.Context, tx storage.Tx) (string, error) {
				calls.Add(1)
				return "row-1", app.insert(c, tx, "row-1")
			})
			if err != nil {
				return nil, err
			}
			if ctx.RetryCount == 0 {
				return nil, NewRetryError("crash after the step committed")
			}
			return json.Marshal(id)
		}})
	})
	fut, err := rig.engine.Client().ActivityNamed("order").Payload(json.RawMessage(`{}`)).Execute(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res := rig.await(t, fut.activityID, 30*time.Second); res.State != storage.ResultOk || string(res.Data) != `"row-1"` {
		t.Fatalf("result = %v %s", res.State, res.Data)
	}
	if calls.Load() != 1 || app.rows(t) != 1 {
		t.Fatalf("step ran %d times, %d rows; want 1 and 1", calls.Load(), app.rows(t))
	}
}

// A retryable step error rolls back the step's writes; the retry writes them
// once.
func TestRunTxRollsBackRetryableFailure(t *testing.T) {
	app := newTxApp(t)
	var calls atomic.Int32
	rig := newStepsRig(t, func(e *WorkerEngine) {
		e.RegisterActivityWithName("order", &funcHandler{fn: func(ctx ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
			_, err := RunTx(ctx, "insert", func(c context.Context, tx storage.Tx) (int, error) {
				if err := app.insert(c, tx, "row-1"); err != nil {
					return 0, err
				}
				if calls.Add(1) == 1 {
					return 0, errors.New("downstream check failed")
				}
				return 1, nil
			})
			if err != nil {
				return nil, err
			}
			return json.RawMessage(`"ok"`), nil
		}})
	})
	fut, err := rig.engine.Client().ActivityNamed("order").Payload(json.RawMessage(`{}`)).MaxRetries(3).Execute(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res := rig.await(t, fut.activityID, 30*time.Second); res.State != storage.ResultOk {
		t.Fatalf("result = %v %s", res.State, res.Data)
	}
	if calls.Load() != 2 || app.rows(t) != 1 {
		t.Fatalf("step ran %d times, %d rows; want 2 and 1", calls.Load(), app.rows(t))
	}
}

// A permanent step failure rolls back and is checkpointed, so a later
// attempt returns it without running the step.
func TestRunTxCheckpointsPermanentFailure(t *testing.T) {
	app := newTxApp(t)
	var calls atomic.Int32
	rig := newStepsRig(t, func(e *WorkerEngine) {
		e.RegisterActivityWithName("order", &funcHandler{fn: func(ctx ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
			_, err := RunTx(ctx, "insert", func(c context.Context, tx storage.Tx) (int, error) {
				calls.Add(1)
				if err := app.insert(c, tx, "row-1"); err != nil {
					return 0, err
				}
				return 0, NewNonRetryError("out of stock")
			})
			if ctx.RetryCount == 0 {
				return nil, NewRetryError("retry for another reason")
			}
			return nil, err
		}})
	})
	fut, err := rig.engine.Client().ActivityNamed("order").Payload(json.RawMessage(`{}`)).MaxRetries(3).Execute(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res := rig.await(t, fut.activityID, 30*time.Second); res.State != storage.ResultErr || !strings.Contains(string(res.Data), "out of stock") {
		t.Fatalf("result = %v %s, want the stored failure", res.State, res.Data)
	}
	if calls.Load() != 1 || app.rows(t) != 0 {
		t.Fatalf("step ran %d times, %d rows; want 1 and 0", calls.Load(), app.rows(t))
	}
}

// A handler's InTx spawn is fenced on its claim and commits with the
// handler's own transaction.
func TestHandlerSpawnsInItsOwnTransaction(t *testing.T) {
	app := newTxApp(t)
	rig := newStepsRig(t, func(e *WorkerEngine) {
		e.RegisterActivityWithName("parent", &funcHandler{fn: func(ctx ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
			tx, err := app.pool.Begin(ctx.Ctx)
			if err != nil {
				return nil, err
			}
			defer tx.Rollback(ctx.Ctx)
			if err := app.insert(ctx.Ctx, postgres.Tx(tx), "parent-row"); err != nil {
				return nil, err
			}
			fut, err := ctx.ActivityExecutor.ActivityNamed("child").Step("child").Payload(json.RawMessage(`{}`)).InTx(postgres.Tx(tx)).Execute(ctx.Ctx)
			if err != nil {
				return nil, err
			}
			if err := tx.Commit(ctx.Ctx); err != nil {
				return nil, err
			}
			return fut.GetResult(ctx.Ctx)
		}})
		e.RegisterActivityWithName("child", &funcHandler{fn: func(_ ActivityContext, _ json.RawMessage) (json.RawMessage, error) {
			return json.RawMessage(`"child done"`), nil
		}})
	})
	fut, err := rig.engine.Client().ActivityNamed("parent").Payload(json.RawMessage(`{}`)).Execute(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res := rig.await(t, fut.activityID, 30*time.Second); res.State != storage.ResultOk || string(res.Data) != `"child done"` {
		t.Fatalf("result = %v %s", res.State, res.Data)
	}
	if app.rows(t) != 1 {
		t.Fatalf("rows = %d, want 1", app.rows(t))
	}
}

// RunTx refuses a hand-built context: there is no claim to fence on.
func TestRunTxNeedsAnEngine(t *testing.T) {
	_, err := RunTx(ActivityContext{Ctx: context.Background()}, "x", func(context.Context, storage.Tx) (int, error) { return 1, nil })
	if err == nil || retryableError(err) {
		t.Fatalf("hand-built context = %v, want a non-retryable error", err)
	}
}
