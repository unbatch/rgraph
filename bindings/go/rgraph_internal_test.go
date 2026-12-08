package rgraph

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWithSearcherHonorsContextCancellationWhenPoolFull(t *testing.T) {
	ch := make(chan uintptr, 1)
	// Pool is intentionally empty (1 slot occupied by an in-flight query).
	s := &Snapshot{searchers: ch}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := s.withSearcher(ctx, func(sc uintptr) (string, error) {
		t.Fatal("callback must not run when pool is full and context expires")
		return "", nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded when pool is full, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("withSearcher took too long to cancel: %v", elapsed)
	}
}

func TestClampUintptrSaturatesOverflow(t *testing.T) {
	maxPtr := ^uintptr(0)
	if got := clampUintptr(0); got != 0 {
		t.Fatalf("clampUintptr(0) = %d, want 0", got)
	}
	if got := clampUintptr(4096); got != 4096 {
		t.Fatalf("clampUintptr(4096) = %d, want 4096", got)
	}
	if got := clampUintptr(^uint64(0)); got != maxPtr {
		t.Fatalf("clampUintptr(MaxUint64) = %d, want %d", got, maxPtr)
	}
}
