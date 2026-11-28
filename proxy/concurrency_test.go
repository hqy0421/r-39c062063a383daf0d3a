package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	"github.com/go-kratos/gateway/client"
	"github.com/go-kratos/gateway/middleware"
	"google.golang.org/protobuf/types/known/durationpb"
)

// emptyBody returns a fresh empty response body for every upstream response,
// so concurrent responses never share one reader.
func emptyBody() io.ReadCloser {
	return io.NopCloser(bytes.NewReader(nil))
}

// syncResponseWriter is a thread-safe http.ResponseWriter for handlers that
// are served from a goroutine while the test asserts on another one.
type syncResponseWriter struct {
	mu         sync.Mutex
	statusCode int
	header     http.Header
	body       []byte
	headerCh   chan struct{}
	headerOnce sync.Once
}

func newSyncResponseWriter() *syncResponseWriter {
	return &syncResponseWriter{header: make(http.Header), headerCh: make(chan struct{})}
}

func (w *syncResponseWriter) Header() http.Header { return w.header }

func (w *syncResponseWriter) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.body = append(w.body, b...)
	return len(b), nil
}

func (w *syncResponseWriter) WriteHeader(statusCode int) {
	w.mu.Lock()
	w.statusCode = statusCode
	w.mu.Unlock()
	w.headerOnce.Do(func() { close(w.headerCh) })
}

func (w *syncResponseWriter) status() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.statusCode
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", msg)
}

func emptyMiddlewareFactory(*config.Middleware) (middleware.MiddlewareV2, error) {
	return middleware.EmptyMiddleware, nil
}

// TestConcurrencyLimiterSharedBudget covers the shared budget semantics: out
// of the shared ceiling, the configured share is always kept for short calls,
// streams may only borrow the rest.
func TestConcurrencyLimiterSharedBudget(t *testing.T) {
	// shared ceiling of 3 slots, 1 of them always reserved for short calls
	l := newConcurrencyLimiter(3, 1)

	// one long stream is running: two slots left, one reserved for short calls
	first := l.acquire(true)
	if first == nil {
		t.Fatal("first stream must be admitted")
	}
	// a second stream borrows the remaining non-reserved slot
	second := l.acquire(true)
	if second == nil {
		t.Fatal("second stream must borrow the last non-reserved slot")
	}
	// streams may never touch the share reserved for short calls
	if a := l.acquire(true); a != nil {
		t.Fatal("stream must not occupy the slot reserved for short calls")
	}
	// a short request arriving right after still gets its reserved share
	short := l.acquire(false)
	if short == nil {
		t.Fatal("short request must get the reserved slot")
	}
	// the shared ceiling is now exhausted for both classes
	if a := l.acquire(false); a != nil {
		t.Fatal("no slot left for another short request")
	}
	if got := l.running(); got != 3 {
		t.Fatalf("running = %d, want 3", got)
	}

	// a stream ending while the reserved slot is occupied frees room that
	// only short calls can use: streams are still capped by the reservation
	first.Release()
	if a := l.acquire(true); a != nil {
		t.Fatal("stream limit must still be reached while the reserved slot is occupied")
	}
	extra := l.acquire(false)
	if extra == nil {
		t.Fatal("short request must use the freed slot")
	}
	extra.Release()

	// a short request ending frees its reserved slot for a stream again
	short.Release()
	third := l.acquire(true)
	if third == nil {
		t.Fatal("released capacity must be borrowable by a stream again")
	}
}

// TestConcurrencyLimiterConcurrent hammers the limiter from many goroutines;
// after all releases the running count must return to exactly zero.
func TestConcurrencyLimiterConcurrent(t *testing.T) {
	l := newConcurrencyLimiter(8, 2)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			a := l.acquire(i%2 == 0)
			if a == nil {
				return
			}
			time.Sleep(time.Millisecond)
			a.Release()
		}(i)
	}
	wg.Wait()
	if got := l.running(); got != 0 {
		t.Fatalf("running = %d, want 0 after all releases", got)
	}
}

// TestConcurrencyLimiterReleaseOnce ensures capacity is released exactly
// once no matter how many times Release is called.
func TestConcurrencyLimiterReleaseOnce(t *testing.T) {
	l := newConcurrencyLimiter(1, 0)
	a := l.acquire(false)
	if a == nil {
		t.Fatal("request must be admitted")
	}
	a.Release()
	a.Release()
	a.Release()
	if got := l.running(); got != 0 {
		t.Fatalf("running = %d, want 0: capacity must be released exactly once", got)
	}
	if l.acquire(false) == nil {
		t.Fatal("slot must be reusable after exactly-once release")
	}
	if got := l.running(); got != 1 {
		t.Fatalf("running = %d, want 1", got)
	}
}

// TestConcurrencyLimiterNoReserved ensures streams may use the whole budget
// when nothing is reserved for short calls.
func TestConcurrencyLimiterNoReserved(t *testing.T) {
	l := newConcurrencyLimiter(2, 0)
	if l.acquire(true) == nil || l.acquire(true) == nil {
		t.Fatal("streams must use the full budget when nothing is reserved")
	}
	if a := l.acquire(true); a != nil {
		t.Fatal("budget must be exhausted")
	}
	if a := l.acquire(false); a != nil {
		t.Fatal("budget must be exhausted for short requests as well")
	}
}

func TestPrepareConcurrencyLimiter(t *testing.T) {
	t.Run("not configured", func(t *testing.T) {
		l, err := prepareConcurrencyLimiter(&config.Endpoint{})
		if err != nil {
			t.Fatal(err)
		}
		if l != nil {
			t.Fatal("limiter must be nil when no concurrency is configured")
		}
	})
	t.Run("zero means unlimited", func(t *testing.T) {
		l, err := prepareConcurrencyLimiter(&config.Endpoint{
			Metadata: map[string]string{MetadataKeyConcurrency: "0"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if l != nil {
			t.Fatal("limiter must be nil for zero concurrency")
		}
	})
	t.Run("invalid value", func(t *testing.T) {
		if _, err := prepareConcurrencyLimiter(&config.Endpoint{
			Metadata: map[string]string{MetadataKeyConcurrency: "abc"},
		}); err == nil {
			t.Fatal("invalid concurrency metadata must return an error")
		}
	})
	t.Run("invalid reserved value", func(t *testing.T) {
		if _, err := prepareConcurrencyLimiter(&config.Endpoint{
			Metadata: map[string]string{
				MetadataKeyConcurrency:         "2",
				MetadataKeyConcurrencyReserved: "abc",
			},
		}); err == nil {
			t.Fatal("invalid reserved metadata must return an error")
		}
	})
	t.Run("reserved is clamped to the total", func(t *testing.T) {
		l, err := prepareConcurrencyLimiter(&config.Endpoint{
			Metadata: map[string]string{
				MetadataKeyConcurrency:         "1",
				MetadataKeyConcurrencyReserved: "5",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if l == nil {
			t.Fatal("limiter must be configured")
		}
		if a := l.acquire(true); a != nil {
			t.Fatal("stream must be rejected when the whole budget is reserved for short calls")
		}
		if a := l.acquire(false); a == nil {
			t.Fatal("short request must be admitted")
		}
	})
}

// streamCall controls one in-flight upstream stream from the test.
type streamCall struct {
	pipe *io.PipeWriter
}

// newStreamProxy builds a proxy with a single stream endpoint whose upstream
// responses stream from an io.Pipe until the test closes them.
func newStreamProxy(t *testing.T, metadata map[string]string) (*Proxy, chan *streamCall) {
	t.Helper()
	c := &config.Gateway{
		Name: "Test",
		Endpoints: []*config.Endpoint{{
			Protocol: config.Protocol_HTTP,
			Path:     "/stream",
			Method:   "GET",
			Stream:   true,
			Timeout:  durationpb.New(30 * time.Second),
			Metadata: metadata,
		}},
	}
	calls := make(chan *streamCall, 16)
	clientFactory := func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(req *http.Request) (*http.Response, error) {
			pr, pw := io.Pipe()
			calls <- &streamCall{pipe: pw}
			// a real upstream body unblocks when the request is canceled
			go func() {
				<-req.Context().Done()
				pr.CloseWithError(req.Context().Err())
			}()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       pr,
				ProtoMajor: 1,
			}, nil
		}), nil
	}
	p, err := New(clientFactory, emptyMiddlewareFactory)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Update(client.NewBuildContext(c), c); err != nil {
		t.Fatal(err)
	}
	return p, calls
}

// serveStreamRequest starts one stream request and waits until the upstream
// was dialed and the response headers were received downstream. The stream
// keeps transmitting data until the returned call is closed.
func serveStreamRequest(t *testing.T, p *Proxy, calls chan *streamCall, req *http.Request) (*syncResponseWriter, *streamCall, chan struct{}) {
	t.Helper()
	w := newSyncResponseWriter()
	done := make(chan struct{})
	go func() {
		p.ServeHTTP(w, req)
		close(done)
	}()
	var call *streamCall
	select {
	case call = <-calls:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream was not dialed")
	}
	select {
	case <-w.headerCh:
	case <-time.After(5 * time.Second):
		t.Fatal("response headers were not received")
	}
	return w, call, done
}

// TestStreamEndpointConcurrency verifies that a stream which already received
// its response headers keeps occupying its slot until the stream ends, that
// rejected requests never dial upstream, and that natural completion,
// abnormal disconnect and cancellation each release the capacity exactly once.
func TestStreamEndpointConcurrency(t *testing.T) {
	p, calls := newStreamProxy(t, map[string]string{
		MetadataKeyConcurrency: "1",
	})

	// the first stream is admitted and keeps transmitting data
	w1, call1, done1 := serveStreamRequest(t, p, calls, httptest.NewRequest("GET", "/stream", nil))

	// headers were received, the stream is still open: the slot is occupied,
	// so the next request is rejected without dialing upstream
	w2 := newSyncResponseWriter()
	p.ServeHTTP(w2, httptest.NewRequest("GET", "/stream", nil))
	if got := w2.status(); got != http.StatusServiceUnavailable {
		t.Fatalf("rejected request status = %d, want %d", got, http.StatusServiceUnavailable)
	}
	select {
	case <-calls:
		t.Fatal("rejected request must not dial upstream")
	case <-time.After(100 * time.Millisecond):
	}

	// natural completion releases the slot
	if err := call1.pipe.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done1:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after the stream ended")
	}
	if got := w1.status(); got != http.StatusOK {
		t.Fatalf("first stream status = %d, want %d", got, http.StatusOK)
	}

	// the slot is free again: a new stream is admitted
	_, call3, done3 := serveStreamRequest(t, p, calls, httptest.NewRequest("GET", "/stream", nil))

	// abnormal disconnect releases the slot
	if err := call3.pipe.CloseWithError(errors.New("upstream gone")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done3:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after abnormal disconnect")
	}

	// cancellation releases the slot
	ctx4, cancel4 := context.WithCancel(context.Background())
	_, _, done4 := serveStreamRequest(t, p, calls, httptest.NewRequest("GET", "/stream", nil).WithContext(ctx4))
	cancel4()
	select {
	case <-done4:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after cancellation")
	}

	// every termination released the capacity exactly once: one more stream
	// is admitted and finishes normally
	_, call5, done5 := serveStreamRequest(t, p, calls, httptest.NewRequest("GET", "/stream", nil))
	if err := call5.pipe.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done5:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after the last stream ended")
	}
}

// TestEndpointConcurrencyRejectedDoesNotDial verifies that a short request
// rejected by the concurrency limit never dials upstream, and that the slot
// of a running short request is released when it completes.
func TestEndpointConcurrencyRejectedDoesNotDial(t *testing.T) {
	c := &config.Gateway{
		Name: "Test",
		Endpoints: []*config.Endpoint{{
			Protocol: config.Protocol_HTTP,
			Path:     "/short",
			Method:   "GET",
			Timeout:  durationpb.New(30 * time.Second),
			Metadata: map[string]string{MetadataKeyConcurrency: "1"},
		}},
	}
	gate := make(chan struct{})
	var dials atomic.Int32
	clientFactory := func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(req *http.Request) (*http.Response, error) {
			dials.Add(1)
			select {
			case <-gate:
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: emptyBody()}, nil
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
		}), nil
	}
	p, err := New(clientFactory, emptyMiddlewareFactory)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Update(client.NewBuildContext(c), c); err != nil {
		t.Fatal(err)
	}

	// the first request occupies the only slot inside the upstream call
	w1 := newSyncResponseWriter()
	done1 := make(chan struct{})
	go func() {
		p.ServeHTTP(w1, httptest.NewRequest("GET", "/short", nil))
		close(done1)
	}()
	waitForCondition(t, 5*time.Second, func() bool { return dials.Load() == 1 }, "first request to dial upstream")

	// the second request is rejected without dialing upstream
	w2 := newSyncResponseWriter()
	p.ServeHTTP(w2, httptest.NewRequest("GET", "/short", nil))
	if got := w2.status(); got != http.StatusServiceUnavailable {
		t.Fatalf("rejected request status = %d, want %d", got, http.StatusServiceUnavailable)
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("dials = %d, want 1: rejected request must not dial upstream", got)
	}

	// completing the first request releases its slot
	close(gate)
	select {
	case <-done1:
	case <-time.After(5 * time.Second):
		t.Fatal("first request did not complete")
	}
	if got := w1.status(); got != http.StatusOK {
		t.Fatalf("first request status = %d, want %d", got, http.StatusOK)
	}

	// the slot is free again
	w3 := newSyncResponseWriter()
	p.ServeHTTP(w3, httptest.NewRequest("GET", "/short", nil))
	if got := w3.status(); got != http.StatusOK {
		t.Fatalf("third request status = %d, want %d", got, http.StatusOK)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("dials = %d, want 2", got)
	}
}

// TestEndpointConcurrencyRetry verifies that all retry attempts of one
// request run under the single admitted slot and the endpoint's original
// total timeout.
func TestEndpointConcurrencyRetry(t *testing.T) {
	c := &config.Gateway{
		Name: "Test",
		Endpoints: []*config.Endpoint{{
			Protocol: config.Protocol_HTTP,
			Path:     "/retry",
			Method:   "GET",
			Timeout:  durationpb.New(30 * time.Second),
			Retry: &config.Retry{
				Attempts: 3,
				Conditions: []*config.Condition{{
					Condition: &config.Condition_ByStatusCode{ByStatusCode: "500-599"},
				}},
			},
			Metadata: map[string]string{MetadataKeyConcurrency: "1"},
		}},
	}
	var calls, running, maxRunning atomic.Int32
	clientFactory := func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(req *http.Request) (*http.Response, error) {
			cur := running.Add(1)
			defer running.Add(-1)
			for {
				max := maxRunning.Load()
				if cur <= max || maxRunning.CompareAndSwap(max, cur) {
					break
				}
			}
			if calls.Add(1) < 3 {
				return &http.Response{StatusCode: http.StatusInternalServerError, Header: make(http.Header), Body: emptyBody()}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: emptyBody()}, nil
		}), nil
	}
	p, err := New(clientFactory, emptyMiddlewareFactory)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Update(client.NewBuildContext(c), c); err != nil {
		t.Fatal(err)
	}

	w := newSyncResponseWriter()
	p.ServeHTTP(w, httptest.NewRequest("GET", "/retry", nil))
	if got := w.status(); got != http.StatusOK {
		t.Fatalf("status = %d, want %d: retries must reuse the admitted slot", got, http.StatusOK)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("upstream calls = %d, want 3", got)
	}
	if got := maxRunning.Load(); got != 1 {
		t.Fatalf("max concurrent upstream calls = %d, want 1", got)
	}
}

// TestEndpointConcurrencyTotalTimeout verifies the endpoint's original total
// timeout still applies when a concurrency limit is configured, and the slot
// is released when the deadline hits.
func TestEndpointConcurrencyTotalTimeout(t *testing.T) {
	c := &config.Gateway{
		Name: "Test",
		Endpoints: []*config.Endpoint{{
			Protocol: config.Protocol_HTTP,
			Path:     "/slow",
			Method:   "GET",
			Timeout:  durationpb.New(100 * time.Millisecond),
			Retry: &config.Retry{
				Attempts:      3,
				PerTryTimeout: durationpb.New(100 * time.Millisecond),
			},
			Metadata: map[string]string{MetadataKeyConcurrency: "1"},
		}},
	}
	var block atomic.Bool
	block.Store(true)
	clientFactory := func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(req *http.Request) (*http.Response, error) {
			if block.Load() {
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: emptyBody()}, nil
		}), nil
	}
	p, err := New(clientFactory, emptyMiddlewareFactory)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Update(client.NewBuildContext(c), c); err != nil {
		t.Fatal(err)
	}

	w1 := newSyncResponseWriter()
	p.ServeHTTP(w1, httptest.NewRequest("GET", "/slow", nil))
	if got := w1.status(); got != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want %d: the original total timeout must still apply", got, http.StatusGatewayTimeout)
	}

	// the timed-out request released its slot
	block.Store(false)
	w2 := newSyncResponseWriter()
	p.ServeHTTP(w2, httptest.NewRequest("GET", "/slow", nil))
	if got := w2.status(); got != http.StatusOK {
		t.Fatalf("status = %d, want %d: timed-out request must have released its slot", got, http.StatusOK)
	}
}

// TestEndpointConcurrencyIndependentRoutes verifies that limits are
// independent per backend route: one exhausted route does not affect others,
// and routes without a configured limit stay unlimited.
func TestEndpointConcurrencyIndependentRoutes(t *testing.T) {
	c := &config.Gateway{
		Name: "Test",
		Endpoints: []*config.Endpoint{{
			Protocol: config.Protocol_HTTP,
			Path:     "/limited",
			Method:   "GET",
			Timeout:  durationpb.New(30 * time.Second),
			Metadata: map[string]string{MetadataKeyConcurrency: "1"},
		}, {
			Protocol: config.Protocol_HTTP,
			Path:     "/other",
			Method:   "GET",
			Timeout:  durationpb.New(30 * time.Second),
			Metadata: map[string]string{MetadataKeyConcurrency: "1"},
		}, {
			Protocol: config.Protocol_HTTP,
			Path:     "/free",
			Method:   "GET",
			Timeout:  durationpb.New(30 * time.Second),
		}},
	}
	gate := make(chan struct{})
	var limitedDials, freeDials atomic.Int32
	clientFactory := func(_ *client.BuildContext, e *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(req *http.Request) (*http.Response, error) {
			switch e.Path {
			case "/limited":
				limitedDials.Add(1)
				select {
				case <-gate:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			case "/free":
				freeDials.Add(1)
				select {
				case <-gate:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: emptyBody()}, nil
		}), nil
	}
	p, err := New(clientFactory, emptyMiddlewareFactory)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Update(client.NewBuildContext(c), c); err != nil {
		t.Fatal(err)
	}

	// occupy the only slot of /limited
	blocked := newSyncResponseWriter()
	done := make(chan struct{})
	go func() {
		p.ServeHTTP(blocked, httptest.NewRequest("GET", "/limited", nil))
		close(done)
	}()
	waitForCondition(t, 5*time.Second, func() bool { return limitedDials.Load() == 1 }, "blocked request to dial upstream")

	// /limited is now exhausted
	w := newSyncResponseWriter()
	p.ServeHTTP(w, httptest.NewRequest("GET", "/limited", nil))
	if got := w.status(); got != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", got, http.StatusServiceUnavailable)
	}

	// the other limited route is not affected
	w = newSyncResponseWriter()
	p.ServeHTTP(w, httptest.NewRequest("GET", "/other", nil))
	if got := w.status(); got != http.StatusOK {
		t.Fatalf("status = %d, want %d: other routes must not be affected", got, http.StatusOK)
	}

	// the route without a configured limit stays unlimited: two concurrent
	// requests are both admitted while /limited is still occupied
	freeDone := make(chan *syncResponseWriter, 2)
	for i := 0; i < 2; i++ {
		go func() {
			fw := newSyncResponseWriter()
			p.ServeHTTP(fw, httptest.NewRequest("GET", "/free", nil))
			freeDone <- fw
		}()
	}
	waitForCondition(t, 5*time.Second, func() bool { return freeDials.Load() == 2 }, "both unlimited requests to dial upstream")

	close(gate)
	for i := 0; i < 2; i++ {
		select {
		case fw := <-freeDone:
			if got := fw.status(); got != http.StatusOK {
				t.Fatalf("status = %d, want %d: unlimited route must not be affected", got, http.StatusOK)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("unlimited request did not complete")
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked request did not complete")
	}
	if got := blocked.status(); got != http.StatusOK {
		t.Fatalf("blocked request status = %d, want %d", got, http.StatusOK)
	}
}
