//go:build go1.27

package runnerq

// The method forms of the generic helpers need generic methods, which Go
// 1.27 introduced. On older toolchains use the package functions RunStep,
// RunTx and Activity; both forms are the same call.

// RunStep is the method form of the package function RunStep:
//
//	receipt, err := ctx.RunStep("charge", func(c context.Context) (Receipt, error) {
//	    return payments.Charge(c, orderID, amount)
//	})
func (c ActivityContext) RunStep[R any](name string, fn Step[R]) (R, error) {
	return RunStep(c, name, fn)
}

// RunTx is the method form of the package function RunTx:
//
//	order, err := ctx.RunTx("reserve-stock", func(c context.Context, tx storage.Tx) (Order, error) {
//	    return inventory.Reserve(c, postgres.PgxTx(tx), orderID)
//	})
func (c ActivityContext) RunTx[R any](name string, fn TxStep[R], opts ...TxOption) (R, error) {
	return RunTx(c, name, fn, opts...)
}

// Activity is the method form of the package function Activity:
//
//	fut, err := ctx.ActivityExecutor.Activity[ResizeImage]().Payload(p).Execute(ctx.Ctx)
func (w *ActivityExecutor) Activity[T any]() *ActivityBuilder {
	return Activity[T](w)
}

// Activity starts a submission of the activity served by handler type T;
// the same call as Activity[T](c).
func (c *Client) Activity[T any]() *ActivityBuilder {
	return Activity[T](c)
}
