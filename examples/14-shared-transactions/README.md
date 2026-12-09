# 14 — Sharing Your Database Transaction

When your tables live in the same Postgres database as RunnerQ, RunnerQ's
writes can join a transaction you already hold. Your rows and the work they
cause then commit together, or not at all.

## What this shows

A shop's order flow uses all three primitives:

- **Checkout** inserts the order and enqueues its `FulfilOrder` workflow with
  `.InTx(tx)` in one transaction. A checkout that fails before commit
  leaves neither the order nor the workflow behind.
- **`FulfilOrder`** reserves a mug with `runnerq.RunTx`. The stock decrement
  and the step's checkpoint commit together, so when the worker "crashes"
  right after reserving, the retry doesn't reserve again. Then it waits for
  payment.
- **The payment webhook** marks the order paid and signals the workflow with
  `client.SignalByKeyTx` in one transaction. A delivery that rolls back changes
  nothing and the workflow keeps waiting; the redelivery commits and wakes it.

## Run it

```bash
docker compose up -d        # from the examples/ directory, if not already up
go run .
```

## Expected output

```text
checkout order-17b3060a-declined failed: card declined before commit
  → order rows: 0, workflow exists: false     ← rollback took both

checkout order-17b3060a committed
FulfilOrder order-17b3060a attempt #0
  ▶ reserve-stock EXECUTING (run #1)
  ✗ worker crashed after reserving (simulated)
FulfilOrder order-17b3060a attempt #1
  ✓ stock reserved; 9 left                    ← replayed, not re-run
payment webhook rolled back (simulated failure) — workflow keeps waiting
payment webhook committed
FulfilOrder order-17b3060a attempt #1         ← woken by the committed signal
  ✓ stock reserved; 9 left
  ✓ payment received: {"amount": 4999}
  ✓ shipped

✓ done: {"order": "order-17b3060a", "status": "shipped"}
  reserve-stock ran 1 time(s); mugs on hand: 9 (started with 10); order status: shipped
  → one mug reserved, even though the worker crashed after reserving.
```

## The key idea

```go
// Checkout: the order and its workflow, or neither.
tx, _ := pool.Begin(ctx)
defer tx.Rollback(ctx)
tx.Exec(ctx, `INSERT INTO shop_orders ...`)
runnerq.Activity[FulfilOrder](client).Payload(p).
    IdempotencyKeyOption(orderID, runnerq.ReturnExisting).
    InTx(postgres.Tx(tx)).Execute(ctx)
tx.Commit(ctx)

// In the handler: the decrement and its checkpoint, exactly once.
left, err := runnerq.RunTx(ctx, "reserve-stock", func(c context.Context, tx storage.Tx) (int, error) {
    var left int
    err := postgres.PgxTx(tx).QueryRow(c, `UPDATE shop_inventory SET on_hand = on_hand - 1 ... RETURNING on_hand`).Scan(&left)
    return left, err
})

// Payment webhook: the status change and the wake-up, together.
tx.Exec(ctx, `UPDATE shop_orders SET status = 'paid' WHERE id = $1`, orderID)
client.SignalByKeyTx(ctx, postgres.Tx(tx), runnerq.NameOf[FulfilOrder](), orderID, "payment", payload)
tx.Commit(ctx)
```

Compare `RunStep` in [04](../04-checkpoint-side-effects/): a crash after its
function but before the checkpoint re-runs the function. `RunTx` closes that
gap for database writes, because both commit in the same transaction. It's
only for the database: don't call HTTP APIs inside it, since the step may run
again after a serialization failure.

See [Durable Execution](../../docs/durable-execution.md#sharing-your-database-transaction)
for the full rules.
