package resilience

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// ErrShed is returned when a bulkhead is full and the caller did not get a slot in time.
var ErrShed = errors.New("overloaded: request shed")

// Bulkhead limits how many calls of one kind run at once. A caller that finds it full waits
// at most MaxWait for a slot and is then rejected. Separate bulkheads keep one kind of traffic
// (a flood of reads) from taking every goroutine and connection that another (votes) needs,
// and rejecting early keeps the latency of the accepted calls bounded instead of letting a
// queue grow without limit.
type Bulkhead struct {
	name    string
	slots   chan struct{}
	maxWait time.Duration

	inFlight atomic.Int64
	shed     atomic.Int64
}

// NewBulkhead allows limit concurrent calls; a caller waits at most maxWait for a slot.
func NewBulkhead(name string, limit int, maxWait time.Duration) *Bulkhead {
	return &Bulkhead{name: name, slots: make(chan struct{}, limit), maxWait: maxWait}
}

// Acquire takes a slot. The returned function releases it and must be called exactly once.
func (b *Bulkhead) Acquire(ctx context.Context) (func(), error) {
	select {
	case b.slots <- struct{}{}:
	default:
		if b.maxWait <= 0 {
			b.shed.Add(1)
			return nil, ErrShed
		}
		timer := time.NewTimer(b.maxWait)
		defer timer.Stop()
		select {
		case b.slots <- struct{}{}:
		case <-timer.C:
			b.shed.Add(1)
			return nil, ErrShed
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	b.inFlight.Add(1)
	var released atomic.Bool
	return func() {
		if released.CompareAndSwap(false, true) {
			b.inFlight.Add(-1)
			<-b.slots
		}
	}, nil
}

// Name returns the name given at creation.
func (b *Bulkhead) Name() string { return b.name }

// Limit returns the maximum number of concurrent calls.
func (b *Bulkhead) Limit() int { return cap(b.slots) }

// InFlight returns the calls holding a slot now.
func (b *Bulkhead) InFlight() int64 { return b.inFlight.Load() }

// Shed returns how many callers were rejected so far.
func (b *Bulkhead) Shed() int64 { return b.shed.Load() }
