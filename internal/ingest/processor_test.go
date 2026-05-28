package ingest

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"
)

// recordingSink counts stored readings in a thread-safe way so we can assert on
// behaviour under concurrent workers.
type recordingSink struct {
	mu     sync.Mutex
	stored []Reading
	delay  time.Duration
}

func (s *recordingSink) Store(ctx context.Context, r Reading) error {
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	s.stored = append(s.stored, r)
	s.mu.Unlock()
	return nil
}

func (s *recordingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.stored)
}

func TestProcessor_DrainsAllOnShutdown(t *testing.T) {
	sink := &recordingSink{}
	p := NewProcessor(sink, 4, 16)

	const n = 200
	for i := 0; i < n; i++ {
		r := validReading()
		r.ReadingID = "r-" + strconv.Itoa(i)
		if err := p.Submit(context.Background(), r); err != nil {
			t.Fatalf("submit %d failed: %v", i, err)
		}
	}

	// Shutdown must wait for the queue to fully drain.
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown returned error: %v", err)
	}

	if got := sink.count(); got != n {
		t.Fatalf("expected %d readings stored after drain, got %d", n, got)
	}
	received, accepted, _ := p.Stats()
	if received != n || accepted != n {
		t.Fatalf("stats mismatch: received=%d accepted=%d want %d", received, accepted, n)
	}
}

func TestProcessor_RejectsInvalidWithoutEnqueue(t *testing.T) {
	sink := &recordingSink{}
	p := NewProcessor(sink, 2, 8)
	defer p.Shutdown(context.Background())

	bad := validReading()
	bad.Metric = "nonsense"
	if err := p.Submit(context.Background(), bad); err == nil {
		t.Fatal("expected invalid reading to be rejected")
	}

	_, _, rejected := p.Stats()
	if rejected != 1 {
		t.Fatalf("expected 1 rejected, got %d", rejected)
	}
}

func TestProcessor_RespectsCancelledContext(t *testing.T) {
	// A slow sink plus a tiny queue forces Submit to block, so a cancelled
	// context must cause Submit to return rather than hang.
	sink := &recordingSink{delay: 50 * time.Millisecond}
	p := NewProcessor(sink, 1, 1)
	defer p.Shutdown(context.Background())

	// Fill the single worker and the single queue slot.
	_ = p.Submit(context.Background(), validReading())
	_ = p.Submit(context.Background(), validReading())

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled

	if err := p.Submit(ctx, validReading()); err == nil {
		t.Fatal("expected submit to fail on cancelled context")
	}
}
