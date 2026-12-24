package storage

import "context"

// Share the budget across CAS and Hub. Acquire only at leaf transfers.
var transfers = make(chan struct{}, 8)

func AcquireTransfer(ctx context.Context) (func(), error) {
	select {
	case transfers <- struct{}{}:
		return func() { <-transfers }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
