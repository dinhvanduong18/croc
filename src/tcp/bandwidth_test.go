package tcp

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWithRelayBandwidthLimitValidation(t *testing.T) {
	s := newDefaultServer()
	require.NoError(t, WithRelayBandwidthLimit(0)(s))
	require.Equal(t, int64(0), s.relayBandwidthLimit)

	require.NoError(t, WithRelayBandwidthLimit(1024*1024)(s))
	require.Equal(t, int64(1024*1024), s.relayBandwidthLimit)

	require.Error(t, WithRelayBandwidthLimit(-1)(s))
}

func TestTokenBucketRateLimit(t *testing.T) {
	const limitBytesPerSec = 256 * 1024 // 256 KB/s
	const payloadSize = 512 * 1024      // 512 KB -> should take ~1.8s-2.2s (minus initial burst)

	payload := bytes.Repeat([]byte("A"), payloadSize)
	limiter := newTokenBucket(limitBytesPerSec)
	limited := newRateLimitedReader(bytes.NewReader(payload), limiter)

	var dst bytes.Buffer
	start := time.Now()
	n, err := copyWithBuffer(&dst, limited)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.Equal(t, int64(payloadSize), n)
	require.Equal(t, payload, dst.Bytes())
	// With initial burst of 32KB, remaining 480KB at 256KB/s takes ~1.875s.
	require.GreaterOrEqual(t, elapsed, 1500*time.Millisecond)
}

func BenchmarkPipeWithoutPool(b *testing.B) {
	payload := bytes.Repeat([]byte("B"), 256*1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := io.Copy(io.Discard, bytes.NewReader(payload))
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPipeWithPool(b *testing.B) {
	payload := bytes.Repeat([]byte("B"), 256*1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := copyWithBuffer(io.Discard, bytes.NewReader(payload))
		if err != nil {
			b.Fatal(err)
		}
	}
}
