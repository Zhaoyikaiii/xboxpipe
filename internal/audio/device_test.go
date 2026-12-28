package audio

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOutputChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		changes := make(chan struct{}, 1)
		var calls atomic.Int32
		go watchOutputChanges(ctx, changes, func() { calls.Add(1) })
		check := func(wait time.Duration, want int32) {
			t.Helper()
			time.Sleep(wait)
			synctest.Wait()
			if calls := calls.Load(); calls != want {
				t.Fatalf("got %d scans, want %d", calls, want)
			}
		}
		check(time.Millisecond, 1)
		for range 3 {
			changes <- struct{}{}
			check(40*time.Millisecond, 1)
		}
		check(200*time.Millisecond, 2)
		check(time.Second, 3)
		check(15*time.Second, 4)
		cancel()
		check(time.Minute, 4)
	})
}
