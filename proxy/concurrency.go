package proxy

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
)

// ErrConcurrencyLimitExceeded is returned when an endpoint has no free
// concurrency slot; the request is rejected before dialing upstream.
var ErrConcurrencyLimitExceeded = errors.New("concurrency limit exceeded")

const (
	// MetadataKeyConcurrency is the endpoint metadata key for the total number
	// of concurrently running requests admitted on one endpoint. The budget is
	// shared by short requests and long-lived streams.
	MetadataKeyConcurrency = "concurrency"
	// MetadataKeyConcurrencyReserved is the endpoint metadata key for the
	// number of slots, out of the shared budget, that are always reserved for
	// short (non-stream) requests. Streams may only borrow the remaining share.
	MetadataKeyConcurrencyReserved = "concurrency-reserved"
)

// concurrencyLimiter admits requests on one endpoint up to a shared budget.
//
// Out of `total` slots, `reserved` slots are always kept for short requests,
// so streams may only borrow the remaining total-reserved share. A request
// occupies its slot for as long as it is running: in particular a stream
// keeps occupying its slot after the response headers were received and
// until the stream ends.
type concurrencyLimiter struct {
	total    int64
	reserved int64
	inflight atomic.Int64
}

func newConcurrencyLimiter(total, reserved int64) *concurrencyLimiter {
	if reserved < 0 {
		reserved = 0
	}
	if reserved > total {
		reserved = total
	}
	return &concurrencyLimiter{total: total, reserved: reserved}
}

// prepareConcurrencyLimiter builds the endpoint limiter from its metadata.
// It returns a nil limiter (unlimited) when no concurrency is configured.
func prepareConcurrencyLimiter(e *config.Endpoint) (*concurrencyLimiter, error) {
	total, err := parseConcurrencyMetadata(e, MetadataKeyConcurrency)
	if err != nil {
		return nil, err
	}
	if total <= 0 {
		return nil, nil
	}
	reserved, err := parseConcurrencyMetadata(e, MetadataKeyConcurrencyReserved)
	if err != nil {
		return nil, err
	}
	return newConcurrencyLimiter(total, reserved), nil
}

func parseConcurrencyMetadata(e *config.Endpoint, key string) (int64, error) {
	raw, ok := e.Metadata[key]
	if !ok || raw == "" {
		return 0, nil
	}
	val, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid endpoint metadata %q: %q: %w", key, raw, err)
	}
	return val, nil
}

// acquire tries to take one slot for a running request. Streams may only
// borrow the share that is not reserved for short requests. It returns nil
// when no slot is available; the caller must then reject the request without
// dialing upstream.
func (l *concurrencyLimiter) acquire(stream bool) *admission {
	limit := l.total
	if stream {
		limit -= l.reserved
	}
	for {
		inflight := l.inflight.Load()
		if inflight >= limit {
			return nil
		}
		if l.inflight.CompareAndSwap(inflight, inflight+1) {
			return &admission{limiter: l}
		}
	}
}

// running returns the number of requests currently occupying a slot.
func (l *concurrencyLimiter) running() int64 {
	return l.inflight.Load()
}

// admission is one held concurrency slot. Release frees the slot exactly
// once, no matter how the request ended: canceled, completed or disconnected.
type admission struct {
	limiter *concurrencyLimiter
	once    sync.Once
}

// Release frees the held slot; it is safe to call multiple times.
func (a *admission) Release() {
	a.once.Do(func() {
		a.limiter.inflight.Add(-1)
	})
}
