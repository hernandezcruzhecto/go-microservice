package ingest

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Sink is where accepted readings go next — a database, a message queue, an
// analytics stream. It's an interface so the processor doesn't care, and tests
// can pass a fake that records what it received.
type Sink interface {
	Store(ctx context.Context, r Reading) error
}

// Processor fans incoming readings out across a fixed pool of workers. The pool
// size bounds concurrency (and therefore load on the downstream sink), and the
// buffered channel provides backpressure: when workers can't keep up, Submit
// blocks rather than letting an unbounded queue grow until the process OOMs.
//
// This is the pattern behind "high-performance concurrent systems" — bounded
// concurrency with backpressure, clean shutdown via context, and lock-free
// counters for stats.
type Processor struct {
	sink    Sink
	jobs    chan Reading
	wg      sync.WaitGroup
	now     func() time.Time

	received atomic.Uint64
	accepted atomic.Uint64
	rejected atomic.Uint64
}

// NewProcessor starts `workers` goroutines reading from a queue of depth
// `queueDepth`. The workers run until Shutdown is called.
func NewProcessor(sink Sink, workers, queueDepth int) *Processor {
	p := &Processor{
		sink: sink,
		jobs: make(chan Reading, queueDepth),
		now:  time.Now,
	}
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

func (p *Processor) worker() {
	defer p.wg.Done()
	for r := range p.jobs {
		// A per-reading timeout prevents one slow sink call from pinning a
		// worker forever. The parent is Background here because the submitting
		// RPC may have already returned for the streaming path.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := p.sink.Store(ctx, r); err != nil {
			p.rejected.Add(1)
		} else {
			p.accepted.Add(1)
		}
		cancel()
	}
}

// Submit validates and enqueues a reading. It respects the caller's context:
// if the client disconnects or the deadline passes while we're blocked on a
// full queue, we abandon the submit instead of blocking indefinitely.
func (p *Processor) Submit(ctx context.Context, r Reading) error {
	p.received.Add(1)
	if err := Validate(r, p.now()); err != nil {
		p.rejected.Add(1)
		return err
	}
	select {
	case p.jobs <- r:
		return nil
	case <-ctx.Done():
		p.rejected.Add(1)
		return ctx.Err()
	}
}

// Stats returns a point-in-time snapshot. The atomics mean this is safe to call
// concurrently with active processing without locking.
func (p *Processor) Stats() (received, accepted, rejected uint64) {
	return p.received.Load(), p.accepted.Load(), p.rejected.Load()
}

// Shutdown stops accepting new work and waits for in-flight readings to drain,
// bounded by ctx. Returns ctx.Err() if the deadline hits before the queue
// empties — the caller can then decide whether to wait longer or force exit.
func (p *Processor) Shutdown(ctx context.Context) error {
	close(p.jobs)
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
