// 14 — Sharing Your Database Transaction
//
// Your shop's tables and RunnerQ live in the same Postgres database. Three
// primitives let RunnerQ's writes join a transaction you already hold, so your
// rows and the work they cause commit together or not at all.
//
// .InTx(tx) enqueues in your transaction, a transactional outbox: the order
// row and the workflow that fulfils it appear together, or neither does.
// client.SignalByKeyTx signals in your transaction: the payment webhook marks
// the order paid and wakes the workflow atomically. runnerq.RunTx runs a step
// as a transaction: its writes and its checkpoint commit together, so a retry
// never reserves stock twice.
//
//	docker compose up -d        # from the examples/ directory
//	go run .
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/runnerq/runnerq-go"
	"github.com/runnerq/runnerq-go/storage"
	"github.com/runnerq/runnerq-go/storage/postgres"
)

var reserveRuns atomic.Int32

// FulfilOrder reserves stock, waits for payment, then ships.
type FulfilOrder struct {
	runnerq.DefaultDeadLetterHandler
}

type Order struct {
	ID  string `json:"id"`
	SKU string `json:"sku"`
}

func (h *FulfilOrder) Handle(ctx runnerq.ActivityContext, payload json.RawMessage) (json.RawMessage, error) {
	var order Order
	if err := json.Unmarshal(payload, &order); err != nil {
		return nil, runnerq.NewNonRetryError("bad payload: " + err.Error())
	}
	fmt.Printf("FulfilOrder %s attempt #%d\n", order.ID, ctx.RetryCount)

	// The stock decrement and this step's checkpoint commit in ONE
	// transaction. If the process dies after the commit, the retry finds the
	// checkpoint and never touches the stock again.
	left, err := runnerq.RunTx(ctx, "reserve-stock", func(c context.Context, tx storage.Tx) (int, error) {
		fmt.Printf("  ▶ reserve-stock EXECUTING (run #%d)\n", reserveRuns.Add(1))
		var left int
		err := postgres.PgxTx(tx).QueryRow(c,
			`UPDATE shop_inventory SET on_hand = on_hand - 1 WHERE sku = $1 AND on_hand > 0 RETURNING on_hand`,
			order.SKU).Scan(&left)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, runnerq.NewNonRetryError("out of stock") // rolled back and stored
		}
		return left, err
	})
	if err != nil {
		return nil, err
	}

	// Simulate a crash right after the reservation committed.
	if ctx.RetryCount == 0 {
		fmt.Println("  ✗ worker crashed after reserving (simulated)")
		return nil, runnerq.NewRetryError("simulated crash")
	}
	fmt.Printf("  ✓ stock reserved; %d left\n", left)

	// Park until the payment webhook signals — holds no worker meanwhile.
	paid, err := ctx.WaitForSignal("payment", time.Hour)
	if err != nil {
		return nil, err
	}
	fmt.Printf("  ✓ payment received: %s\n", paid)

	if _, err := runnerq.RunTx(ctx, "mark-shipped", func(c context.Context, tx storage.Tx) (bool, error) {
		_, err := postgres.PgxTx(tx).Exec(c, `UPDATE shop_orders SET status = 'shipped' WHERE id = $1`, order.ID)
		return err == nil, err
	}); err != nil {
		return nil, err
	}
	fmt.Println("  ✓ shipped")
	return json.Marshal(map[string]string{"order": order.ID, "status": "shipped"})
}

// placeOrder is the checkout handler: the order row and the workflow that
// fulfils it commit together. fail simulates a checkout that errors after
// enqueuing.
func placeOrder(ctx context.Context, pool *pgxpool.Pool, client *runnerq.Client, order Order, fail bool) (*runnerq.ActivityFuture, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) // no-op after Commit

	if _, err := tx.Exec(ctx, `INSERT INTO shop_orders (id, sku, status) VALUES ($1, $2, 'placed')`, order.ID, order.SKU); err != nil {
		return nil, err
	}
	payload, _ := json.Marshal(order)
	fut, err := runnerq.Activity[FulfilOrder](client).
		Payload(payload).
		IdempotencyKeyOption(order.ID, runnerq.ReturnExisting).
		InTx(postgres.Tx(tx)).
		Execute(ctx)
	if err != nil {
		return nil, err
	}
	if fail {
		return fut, errors.New("card declined before commit")
	}
	return fut, tx.Commit(ctx)
}

// paymentWebhook marks the order paid and wakes its workflow atomically.
// commit=false simulates a webhook whose handler fails after signalling.
func paymentWebhook(ctx context.Context, pool *pgxpool.Pool, client *runnerq.Client, orderID string, commit bool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `UPDATE shop_orders SET status = 'paid' WHERE id = $1`, orderID); err != nil {
		return err
	}
	if err := client.SignalByKeyTx(ctx, postgres.Tx(tx), runnerq.NameOf[FulfilOrder](), orderID,
		"payment", json.RawMessage(`{"amount":4999}`)); err != nil {
		return err
	}
	if !commit {
		return nil // rolled back by the deferred Rollback: no status change, no signal
	}
	return tx.Commit(ctx)
}

func main() {
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, databaseURL())
	if err != nil {
		log.Fatalf("connect app pool: %v", err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `
		DROP TABLE IF EXISTS shop_orders, shop_inventory;
		CREATE TABLE shop_inventory (sku text PRIMARY KEY, on_hand int NOT NULL);
		CREATE TABLE shop_orders (id text PRIMARY KEY, sku text NOT NULL, status text NOT NULL);
		INSERT INTO shop_inventory VALUES ('mug', 10);`); err != nil {
		log.Fatalf("create shop tables: %v", err)
	}

	backend, err := postgres.New(ctx, databaseURL(), "shared_tx_demo")
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	engine, err := runnerq.Builder().Backend(backend).MaxWorkers(4).Build()
	if err != nil {
		log.Fatalf("build: %v", err)
	}
	engine.RegisterActivity(&FulfilOrder{})
	client := engine.Client()

	engineDone := make(chan struct{})
	go func() {
		defer close(engineDone)
		if err := engine.Start(ctx); err != nil {
			log.Printf("engine stopped: %v", err)
		}
	}()
	defer func() {
		engine.Stop()
		<-engineDone
		backend.Close()
	}()

	run := strings.Split(uuid.NewString(), "-")[0] // fresh order ids per run

	// 1. A checkout that fails after enqueuing: the rollback takes the order
	//    row AND the workflow with it.
	declined := Order{ID: "order-" + run + "-declined", SKU: "mug"}
	rolledBack, err := placeOrder(ctx, pool, client, declined, true)
	fmt.Printf("checkout %s failed: %v\n", declined.ID, err)
	_, getErr := client.Get(ctx, rolledBack.ActivityID())
	fmt.Printf("  → order rows: %d, workflow exists: %t\n\n",
		count(ctx, pool, `SELECT count(*) FROM shop_orders WHERE id = $1`, declined.ID),
		!runnerq.IsActivityNotFound(getErr))

	// 2. A checkout that commits: the workflow starts only now.
	order := Order{ID: "order-" + run, SKU: "mug"}
	future, err := placeOrder(ctx, pool, client, order, false)
	if err != nil {
		log.Fatalf("checkout: %v", err)
	}
	fmt.Printf("checkout %s committed\n", order.ID)

	// 3. The payment webhook: a failed delivery rolls back and the workflow
	//    keeps waiting; the redelivery commits and wakes it.
	time.Sleep(3 * time.Second)
	if err := paymentWebhook(ctx, pool, client, order.ID, false); err != nil {
		log.Fatalf("webhook: %v", err)
	}
	fmt.Println("payment webhook rolled back (simulated failure) — workflow keeps waiting")
	time.Sleep(time.Second)
	if err := paymentWebhook(ctx, pool, client, order.ID, true); err != nil {
		log.Fatalf("webhook: %v", err)
	}
	fmt.Println("payment webhook committed")

	resultCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	result, err := future.GetResult(resultCtx)
	if err != nil {
		log.Fatalf("workflow failed: %v", err)
	}

	var status string
	_ = pool.QueryRow(ctx, `SELECT status FROM shop_orders WHERE id = $1`, order.ID).Scan(&status)
	fmt.Printf("\n✓ done: %s\n", result)
	fmt.Printf("  reserve-stock ran %d time(s); mugs on hand: %d (started with 10); order status: %s\n",
		reserveRuns.Load(), count(ctx, pool, `SELECT on_hand FROM shop_inventory WHERE sku = 'mug'`), status)
	fmt.Println("  → one mug reserved, even though the worker crashed after reserving.")
}

func count(ctx context.Context, pool *pgxpool.Pool, query string, args ...any) int {
	var n int
	if err := pool.QueryRow(ctx, query, args...).Scan(&n); err != nil {
		log.Fatalf("query: %v", err)
	}
	return n
}

func databaseURL() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return "postgres://postgres:runnerq@localhost:5432/runnerq"
}
