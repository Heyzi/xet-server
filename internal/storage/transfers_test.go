package storage

import (
	"context"
	"testing"
)

func TestTransferLimit(t *testing.T) {
	for range cap(transfers) {
		release, err := AcquireTransfer(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := AcquireTransfer(ctx); err != context.Canceled {
		t.Fatal(err)
	}
}
