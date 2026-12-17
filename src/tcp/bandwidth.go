package tcp

import (
	"io"
	"sync"
	"time"
)

// tokenBucket implements a thread-safe token bucket rate limiter in bytes per second.
type tokenBucket struct {
	mu         sync.Mutex
	rate       float64
	burst      float64
	tokens     float64
	lastRefill time.Time
}

func newTokenBucket(bytesPerSec int64) *tokenBucket {
	rate := float64(bytesPerSec)
	burst := max(float64(32*1024), rate/10)
	if burst > rate {
		burst = rate
	}
	return &tokenBucket{
		rate:       rate,
		burst:      burst,
		tokens:     burst,
		lastRefill: time.Now(),
	}
}

// WaitN blocks until n tokens are available in the bucket.
func (tb *tokenBucket) WaitN(n int) {
	if n <= 0 || tb.rate <= 0 {
		return
	}

	tb.mu.Lock()
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill).Seconds()
	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.burst {
		tb.tokens = tb.burst
	}
	tb.lastRefill = now

	tb.tokens -= float64(n)
	var waitDuration time.Duration
	if tb.tokens < 0 {
		waitDuration = time.Duration((-tb.tokens / tb.rate) * float64(time.Second))
	}
	tb.mu.Unlock()

	if waitDuration > 0 {
		time.Sleep(waitDuration)
	}
}

// rateLimitedReader wraps an io.Reader and throttles reads using a tokenBucket.
type rateLimitedReader struct {
	r       io.Reader
	limiter *tokenBucket
}

func newRateLimitedReader(r io.Reader, limiter *tokenBucket) *rateLimitedReader {
	return &rateLimitedReader{
		r:       r,
		limiter: limiter,
	}
}

func (rl *rateLimitedReader) Read(p []byte) (int, error) {
	maxChunk := int(rl.limiter.burst)
	if maxChunk > 0 && len(p) > maxChunk {
		p = p[:maxChunk]
	}
	n, err := rl.r.Read(p)
	if n > 0 {
		rl.limiter.WaitN(n)
	}
	return n, err
}
