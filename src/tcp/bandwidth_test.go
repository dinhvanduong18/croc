package tcp

import (
	"bytes"
	"io"
	"net"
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
	require.Less(t, elapsed, 3*time.Second)
}

func TestPipeWithProtocolAndLimit(t *testing.T) {
	const limitBytesPerSec = 256 * 1024 // 256 KB/s
	const payloadSize = 512 * 1024      // 512 KB

	client1, relay1 := net.Pipe()
	relay2, client2 := net.Pipe()
	defer client1.Close()
	defer client2.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		pipeWithProtocolAndLimit(relay1, relay2, nil, limitBytesPerSec)
		_ = relay1.Close()
		_ = relay2.Close()
	}()

	payload := bytes.Repeat([]byte("C"), payloadSize)
	errCh := make(chan error, 1)
	go func() {
		_, err := client1.Write(payload)
		_ = client1.Close()
		errCh <- err
	}()

	start := time.Now()
	received, err := io.ReadAll(client2)
	elapsed := time.Since(start)

	require.NoError(t, err)
	require.NoError(t, <-errCh)
	require.Equal(t, payload, received)
	require.GreaterOrEqual(t, elapsed, 1500*time.Millisecond)
	require.Less(t, elapsed, 3*time.Second)
	_ = relay1.Close()
	_ = relay2.Close()
	<-done
}

type plainReader struct{ io.Reader }
type plainWriter struct{ io.Writer }

func BenchmarkPipeWithoutPool(b *testing.B) {
	payload := bytes.Repeat([]byte("B"), 256*1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := io.Copy(plainWriter{io.Discard}, plainReader{bytes.NewReader(payload)})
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
		_, err := copyWithBuffer(plainWriter{io.Discard}, plainReader{bytes.NewReader(payload)})
		if err != nil {
			b.Fatal(err)
		}
	}
}
