# Durable Execution

This is what separates RunnerQ from a plain task queue. An activity handler
that orchestrates work re-runs **from the top** whenever it's retried — after
a crash, a timeout, or a deploy. Durable primitives make that replay cheap and
safe: completed work is checkpointed in Postgres and skipped on replay, and a
workflow can pause for days without holding a worker.

The model is the same as Inngest and DBOS: **not** Temporal-style
deterministic event-sourced replay (which constrains what your code may do),
but **step memoization** — your handler is ordinary Go, and you wrap the parts
that must not repeat.

## The contract (read this once)

- A handler may run **many times**. Code *outside* a durable primitive
  re-executes on every replay. Keep bare code free of side effects, or move
  the side effect into a `runnerq.RunStep`.
- Each durable primitive has a **name**. Names must be **stable across
  retries** and **unique within the handler**. The name is the checkpoint key.
- Delivery is **at-least-once**; checkpoints make recorded successes
  **at-most-once**.

## `runnerq.RunStep` — checkpoint a side effect

```go
receipt, err := runnerq.RunStep(ctx, "charge-card", func(c context.Context) (Receipt, error) {
    return chargeCard(c, payload)   // runs at most once per recorded success
})
```

`fn` is a `runnerq.Step[R]`: it receives a context derived from the
activity's, so the activity timeout still bounds it, and returns any `R` that
round-trips through `encoding/json`. The result is encoded into the
checkpoint and decoded back into `R` on replay. If a deploy changes `R` so
that a stored result no longer decodes, the step fails with a `NonRetryError`
naming it — retrying cannot fix a shape mismatch.

On Go 1.27 and later, `ctx.RunStep("charge-card", fn)` is the same call as a
method. The package function works on every supported toolchain (Go 1.25+).

`ctx.Run(name, func() (json.RawMessage, error))` is the untyped form for
callers already holding JSON. Both share the same checkpoint semantics.

On replay, a step whose result is stored returns it **without re-running
`fn`**. Semantics:

| `fn` returns | Stored? | On replay |
|---|---|---|
| success | yes | returns the stored result |
| `NonRetryError` | yes | returns the same error; `fn` never re-runs |
| retryable error | no | `fn` runs again next attempt |

The one edge: a crash *between* `fn` returning and the checkpoint committing
re-runs `fn`. Make `fn` as idempotent as the downstream allows (pass a
provider idempotency key to your payment API, etc.). See
[example 04](../examples/04-checkpoint-side-effects/). When the side effect is
a write to your own database, [`runnerq.RunTx`](#a-step-that-is-a-transaction-runnerqruntx)
removes the edge.

## `.Step(name)` — memoize a child activity spawn

```go
fut, err := runnerq.Activity[ReserveInventory](ctx.ActivityExecutor).
    Step("reserve").
    Payload(payload).
    Execute(ctx.Ctx)
```

`.Step(name)` derives an idempotency key from `(root, parent, name)` with
`ReturnExisting`. On a parent replay, the same spawn **reattaches to the
existing child** instead of creating a duplicate, and `GetResult` returns its
memoized result. This is how a retried orchestrator fast-forwards through
children it already launched. `Step` is handler-only and incompatible with
`AsRoot`/`IdempotencyKeyOption`. See
[example 03](../examples/03-steps-and-retries/).

## `ctx.Sleep` — a durable timer

```go
ctx.Sleep("cooling-off", 24 * time.Hour)
```

The wake deadline is persisted, so a crash or redeploy mid-sleep resumes with
only the **remainder** — a 24h sleep doesn't restart. A sleep short enough to
fit the handler's timeout budget waits in-process; a longer one **yields**:
the activity is parked in Postgres (the worker is freed entirely) and
re-dispatched when the timer fires. A million sleeping workflows cost a million
rows, not a million goroutines. Always propagate `Sleep`'s error unchanged.
See [example 05](../examples/05-durable-sleep/).

## `ctx.WaitForSignal` — pause for an external event

```go
// In the workflow — parks until delivery (or 48h), holding no worker:
decision, err := ctx.WaitForSignal("approval", 48*time.Hour)
if runnerq.IsSignalTimeout(err) { return escalate(ctx) }

// From anywhere — deliver the signal:
engine.Signal(ctx, activityID, "approval", payload)            // with an engine
runnerq.SignalActivity(ctx, backend, activityID, "approval", payload)  // backend only
```

Signals are **buffered**: one delivered before the wait is reached — or before
the activity even starts — resolves instantly, including on replay. The wait
deadline persists across parks (the timeout measures from the first wait, not
per attempt). Per name, the last delivered payload wins. `timeout` of 0 waits
forever; a timeout surfaces as a non-retryable error (`IsSignalTimeout`). The
handle to signal is `future.ActivityID()`. See
[example 06](../examples/06-human-approval/).

## Sharing your database transaction

Your application and RunnerQ often share one Postgres database. Three
primitives let RunnerQ's writes join a transaction instead of committing on
their own, so your rows and the work they cause are never half done.

### Enqueue in your transaction: `.InTx(tx)`

The transactional outbox: the order row and the activity that ships it
commit together, or neither does.

```go
tx, err := pool.Begin(ctx)
if err != nil { return err }
defer tx.Rollback(ctx)

if _, err := tx.Exec(ctx, `INSERT INTO orders (id, total) VALUES ($1, $2)`, id, total); err != nil {
    return err
}
if _, err := runnerq.Activity[ShipOrder](client).
    Payload(payload).
    IdempotencyKeyOption(id, runnerq.ReturnExisting).
    InTx(postgres.Tx(tx)).
    Execute(ctx); err != nil {
    return err
}
return tx.Commit(ctx)   // the order and its activity become visible together
```

- Workers can claim the activity only after the commit. A rollback leaves no
  activity and releases any idempotency key it claimed.
- Every builder option works, idempotency keys and `.Step(name)` included.
  Inside a handler the spawn is still fenced on the handler's claim.
- RunnerQ never commits, rolls back or retries your transaction. If
  `Execute` fails, roll back: Postgres aborts a transaction after any failed
  statement.
- The returned future works once you have committed.

### Signal in your transaction: `SignalTx`, `SignalByKeyTx`

```go
tx, _ := pool.Begin(ctx)
defer tx.Rollback(ctx)
tx.Exec(ctx, `UPDATE invoices SET status = 'approved' WHERE id = $1`, invoiceID)
client.SignalByKeyTx(ctx, postgres.Tx(tx), "settle-invoice", invoiceID, "approved", payload)
tx.Commit(ctx)   // the waiting workflow wakes only if the approval committed
```

The key lookup runs in the transaction too, so you can enqueue an activity
and signal it in one transaction. `runnerq.SignalActivityTx` and
`runnerq.SignalActivityByKeyTx` do the same with only a backend.

### A step that is a transaction: `runnerq.RunTx`

`RunStep` has one edge: a crash after `fn` but before its checkpoint commits
runs `fn` again. For database work `RunTx` closes it. `fn` runs inside a
transaction on the backend's database, and the step's checkpoint is written
in that same transaction, so `fn`'s writes happen exactly once:

```go
reserved, err := runnerq.RunTx(ctx, "reserve-stock", func(c context.Context, tx storage.Tx) (Reservation, error) {
    return inventory.Reserve(c, postgres.PgxTx(tx), orderID)
})
```

| `fn` returns | Its writes | Stored? | On replay |
|---|---|---|---|
| success | committed with the checkpoint | yes | returns the stored result |
| `NonRetryError` | rolled back | yes | returns the same error; `fn` never re-runs |
| retryable error | rolled back | no | `fn` runs again next attempt |

- Before committing, the step checks inside its transaction that this
  execution still holds the activity's claim. An execution that lost its
  lease rolls back instead of committing next to its replacement.
- A serialization failure or deadlock re-runs `fn` in a fresh transaction a
  few times before the handler's own retry policy takes over. `fn` must
  therefore touch only the database through `tx`: no HTTP calls or other
  effects a rollback can't undo. Use `RunStep` for those.
- `runnerq.WithIsolation(storage.TxSerializable)` raises the isolation
  level (default read committed).
- The tables must live in the backend's database. Step names share `Run`'s
  namespace. On Go 1.27+, `ctx.RunTx(name, fn)` is the method form.

See [example 14](../examples/14-shared-transactions/) for all three in one
order flow.

### Wake-ups

RunnerQ normally sends its `LISTEN/NOTIFY` wake-ups after its own commit,
outside any transaction. It never sees your commit, so these primitives queue
the notification inside your transaction instead. Postgres delivers it only
on commit, so workers and waiters react at once rather than on their
2-second fallback poll. It costs one `NOTIFY` per transaction, which makes
that commit take Postgres's notification lock.

## Awaiting children: parents park, they don't block

When a handler calls `GetResult` on a child, it waits in-process for a short
grace (~2s — fast children stay on the fast path), then **yield-parks** the
parent: no goroutine, no lease, no retry consumed. The child's completion
(success, failure, or dead-letter) wakes the parent, which replays,
fast-forwards through its memoized steps, and continues.

Consequences:

- **A workflow can outlive any number of handler invocations, restarts, and
  deploys.** A parent awaiting a child for hours holds nothing.
- Awaiting longer than the parent's `Timeout` no longer fails it — parking
  isn't a timeout.
- `WaitAll(ctx, futs...)` is already efficient under this model: the first
  unfinished child parks the parent, and each wake fast-forwards the finished
  ones.

## The `waiting` status

Parked activities (durable sleeps, signal waits, parents awaiting children)
sit in a dedicated `waiting` state — distinct from `scheduled` (a `Delay`d
activity) and `processing`. Queries show it with the reason; signal delivery wakes only
`waiting` rows, never `Delay`-scheduled ones.

## Putting it together

```go
func (h *FulfillOrder) Handle(ctx runnerq.ActivityContext, payload json.RawMessage) (json.RawMessage, error) {
    receipt, err := runnerq.RunStep(ctx, "charge", func(c context.Context) (Receipt, error) {
        return chargeCard(c, payload)
    })
    if err != nil { return nil, err }

    fut, err := runnerq.Activity[ShipOrder](ctx.ActivityExecutor).Step("ship").Payload(payload).Execute(ctx.Ctx)
    if err != nil { return nil, err }
    if _, err := fut.GetResult(ctx.Ctx); err != nil { return nil, err }

    if err := ctx.Sleep("delivery-window", 48*time.Hour); err != nil { return nil, err }

    feedback, err := ctx.WaitForSignal("delivered-confirmation", 7*24*time.Hour)
    if runnerq.IsSignalTimeout(err) { feedback = nil } else if err != nil { return nil, err }

    closed, err := runnerq.RunStep(ctx, "close-order", func(c context.Context) (Order, error) {
        return closeOrder(c, receipt, feedback)
    })
    if err != nil { return nil, err }
    return json.Marshal(closed)
}
```

Crash this anywhere and restart: `charge` and `ship` replay from checkpoints,
the sleep resumes its remainder, the signal wait re-parks — no double charge,
no duplicate shipment.

## Versioning across deploys

Step keys are **name-based, not sequence-based**, which makes deploys far more
forgiving than replay-deterministic engines:

- **Reordering** steps — safe.
- **Adding** a step — safe.
- **Removing** a step — safe (leaves a harmless orphaned checkpoint, cleaned by
  [retention](configuration.md#retention)).
- **Renaming** a step while workflows that used the old name are still in
  flight — **dangerous**: the new name is a new key, so the side effect runs
  again.

Rules of thumb:

- Never rename a live `Step`/`Run`/`Sleep`/`WaitForSignal` name.
- Gate behavioral changes on a version field in the payload, not on editing
  live step sequences, or pin work to the code version that started it
  ([Version pinning](versions.md)).
- Remember code between steps re-runs on replay — keep it pure or wrap it.

## Quick reference

| Primitive | What it does | On replay |
|---|---|---|
| `ctx.Run(name, fn)` | checkpoint local work | stored success/permanent-failure returned without re-running `fn` |
| `runnerq.RunTx(ctx, name, fn)` | database writes and their checkpoint in one transaction | writes happened exactly once; stored result returned |
| `.InTx(tx)` spawn | enqueue inside your transaction | the activity exists only if your transaction committed |
| `client.SignalTx` / `SignalByKeyTx` | signal inside your transaction | delivered only if your transaction committed |
| `.Step(name)` spawn | memoize a child spawn | same child reattached; memoized result instant |
| `ctx.Sleep(name, d)` | durable timer | waits only the remainder; long sleeps park (worker freed, no retry) |
| `ctx.WaitForSignal(name, t)` | pause for an event | buffered delivery resolves instantly; deadline persists |
| `fut.GetResult(ctx)` (in handler) | await a child | ~2s grace then parks; child completion wakes it |
