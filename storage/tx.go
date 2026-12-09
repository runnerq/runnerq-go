package storage

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
)

// Tx is a database transaction the caller owns, wrapped by the backend that
// understands it (postgres.Tx wraps a pgx.Tx). A runnerq write made through
// it joins that transaction: it commits or rolls back with the caller's own
// writes, and runnerq never commits, rolls back or retries it.
type Tx interface {
	// Driver names the backend family that can use the transaction, such as
	// "postgres". A backend refuses a Tx of another driver.
	Driver() string
}

// TxStorage is an optional capability: enqueues and signals that join a
// transaction the caller owns, so application writes and the work they
// start commit together or not at all (a transactional outbox).
//
// Each method writes through tx and never ends it. Workers and waiters are
// woken when tx commits; a rollback leaves no trace. An error may leave tx
// unusable (Postgres aborts a transaction on any failed statement), so the
// caller should roll it back.
type TxStorage interface {
	// EnqueueTx enqueues a inside tx. With a.IdempotencyKey set it follows
	// EnqueueIdempotent: a nil result means a was enqueued, otherwise the
	// result describes the key's existing owner and nothing was enqueued.
	EnqueueTx(ctx context.Context, tx Tx, a *QueuedActivity) (*IdempotencyResult, error)
	// EnqueueTxForWorker is EnqueueTx fenced on a handler's claim, as
	// SpawnStorage fences: ErrClaimLost when workerID no longer holds ownerID.
	EnqueueTxForWorker(ctx context.Context, tx Tx, a *QueuedActivity, ownerID uuid.UUID, workerID string) (*IdempotencyResult, error)
	// SignalActivityTx is SignalActivity inside tx.
	SignalActivityTx(ctx context.Context, tx Tx, activityID, signalID uuid.UUID, name string, payload json.RawMessage) error
	// LookupIdempotencyActivityIDTx is LookupIdempotencyActivityID inside tx,
	// so it sees keys the transaction itself claimed.
	LookupIdempotencyActivityIDTx(ctx context.Context, tx Tx, idempotencyKey string) (uuid.UUID, error)
}

// TxIsolation is the isolation level of a transactional step. Empty means
// the backend's default (read committed for Postgres).
type TxIsolation string

const (
	TxReadCommitted  TxIsolation = "read committed"
	TxRepeatableRead TxIsolation = "repeatable read"
	TxSerializable   TxIsolation = "serializable"
)

// TxStep is the work of a transactional step: database writes through tx,
// and the JSON result to checkpoint. It may run more than once when the
// backend retries a serialization failure or deadlock, each time in a fresh
// transaction, so it must not have effects outside tx.
type TxStep func(ctx context.Context, tx Tx) (json.RawMessage, error)

// TxStepStorage is an optional capability: a checkpointed step whose
// database writes commit in one transaction with its checkpoint, so they
// happen exactly once however often the handler is retried or crashes.
type TxStepStorage interface {
	// RunStepTx begins a transaction on the backend's database and runs fn in
	// it. Then, still inside it, it verifies workerID holds ownerID's claim
	// and stores fn's result as the immutable checkpoint checkpointID (step
	// names it, as for StoreCheckpoint). It commits only when all of that
	// succeeds.
	//
	// An error from fn rolls everything back and is returned as fn returned
	// it, except that serialization failures and deadlocks are retried in a
	// fresh transaction a bounded number of times. A lost claim rolls back
	// and returns ErrClaimLost. A checkpoint that already exists rolls back
	// fn's writes and returns the stored result with replayed true.
	RunStepTx(ctx context.Context, ownerID uuid.UUID, workerID string, checkpointID uuid.UUID, step string, isolation TxIsolation, fn TxStep) (result *ActivityResult, replayed bool, err error)
}
