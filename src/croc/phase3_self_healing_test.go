package croc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPhase3ChunkQueueDropPathRequeuesUnackedPrioritized(t *testing.T) {
	const chunkSize = int64(32)
	var doneCount atomic.Int32
	q := newRequestedChunkQueue(nil, 6*chunkSize, chunkSize, func() { doneCount.Add(1) })
	q.requireAck = true
	q.RegisterPath("p0")
	q.RegisterPath("p1")
	q.RegisterPath("p2")

	c0, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	assert.Equal(t, int64(0), c0)

	c1, ok := q.ClaimForPath("p1")
	require.True(t, ok)
	assert.Equal(t, int64(32), c1)

	c2, ok := q.ClaimForPath("p1")
	require.True(t, ok)
	assert.Equal(t, int64(64), c2)

	c3, ok := q.ClaimForPath("p2")
	require.True(t, ok)
	assert.Equal(t, int64(96), c3)

	// Ack chunk 1 (offset 32) on p1 before dropping p1: only offset 64 should be reclaimed.
	q.Ack(c1)

	remaining := q.DropPath("p1")
	assert.Equal(t, 2, remaining)

	// p0's very next claim must prioritize reclaimed offset 64 ahead of range offsets 128, 160.
	reclaimed, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	assert.Equal(t, int64(64), reclaimed)

	c4, ok := q.ClaimForPath("p2")
	require.True(t, ok)
	assert.Equal(t, int64(128), c4)

	c5, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	assert.Equal(t, int64(160), c5)

	// p1 stays closed for claims after DropPath.
	_, ok = q.ClaimForPath("p1")
	assert.False(t, ok)

	q.Ack(c0, c2, c3, c4, c5)
	assert.Equal(t, int32(1), doneCount.Load())
}

func TestPhase3ChunkQueueHedgedRetryOnSlowPath(t *testing.T) {
	const chunkSize = int64(32)
	var mu sync.Mutex
	fakeNow := time.Unix(1_700_000_000, 0)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return fakeNow
	}
	advance := func(d time.Duration) {
		mu.Lock()
		fakeNow = fakeNow.Add(d)
		mu.Unlock()
	}

	var doneCount atomic.Int32
	q := newRequestedChunkQueue(nil, 4*chunkSize, chunkSize, func() { doneCount.Add(1) })
	q.requireAck = true
	q.allowHedge = true
	q.nowFn = nowFn
	q.RegisterPath("p0")
	q.RegisterPath("p1")

	// Build 3 fast RTT samples (~50ms) so medianRTT=50ms -> 2*medianRTT=100ms.
	off0, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	off1, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	off2, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	advance(50 * time.Millisecond)
	q.Ack(off0, off1, off2)

	// Slow path p1 claims the final tail chunk (offset 96) and stalls.
	off3, ok := q.ClaimForPath("p1")
	require.True(t, ok)
	assert.Equal(t, int64(96), off3)

	// Advance past 2*medianRTT (100ms). Idle worker on p0 must receive a hedged copy of offset 96.
	advance(120 * time.Millisecond)
	hedged, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	assert.Equal(t, int64(96), hedged)

	// Acking once finishes both p0 and p1's in-flight entries without double-counting completion.
	q.Ack(96)
	_, okAfter := q.ClaimForPath("p0")
	assert.False(t, okAfter)
	assert.Equal(t, int32(1), doneCount.Load())
}

func TestPhase3ChunkQueueCancellationUnblocksWaitingWorkers(t *testing.T) {
	q := newRequestedChunkQueue(nil, 64, 32, nil)
	q.requireAck = true
	q.RegisterPath("p0")
	q.RegisterPath("p1")

	_, ok := q.ClaimForPath("p0")
	require.True(t, ok)
	_, ok = q.ClaimForPath("p1")
	require.True(t, ok)

	exited := make(chan struct{})
	go func() {
		_, stillOpen := q.ClaimForPath("p0")
		if !stillOpen {
			close(exited)
		}
	}()

	time.Sleep(20 * time.Millisecond)
	q.Close()
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("waiting worker did not exit when chunk queue closed")
	}
}

func TestPhase3ReceiveDataDeduplicatesAndIsolatesAEADCorruption(t *testing.T) {
	chunkSize := int64(models.TCP_BUFFER_SIZE / 2)
	fileSize := 4 * chunkSize
	wantData := make([]byte, fileSize)
	for i := range wantData {
		wantData[i] = byte((i*17 + 5) & 0xff)
	}

	tmpDir := t.TempDir()
	outPath := filepath.Join(tmpDir, "dedup.bin")
	key := bytes.Repeat([]byte{0x5c}, 32)
	aead, err := crypt.NewAESGCM(key)
	require.NoError(t, err)

	ctrlRecv, ctrlPeer := net.Pipe()
	defer ctrlRecv.Close()
	defer ctrlPeer.Close()

	p0Recv, p0Send := net.Pipe()
	p1Recv, p1Send := net.Pipe()
	defer p0Recv.Close()
	defer p0Send.Close()
	defer p1Recv.Close()
	defer p1Send.Close()

	receiver := &Client{
		Options: Options{
			IsSender:   false,
			RoomName:   "phase3-dedup-room",
			OutDir:     tmpDir,
			Overwrite:  true,
			NoPrompt:   true,
			NoCompress: true,
		},
		Key:                append([]byte(nil), key...),
		dataAEAD:           aead,
		peerMultipathRelay: true,
		mutex:              &sync.Mutex{},
		receiveMutex:       &sync.Mutex{},
		stop:               newStop(context.Background()),
		FilesToTransfer: []FileInfo{
			{Name: "dedup.bin", FolderRemote: "./", Size: fileSize},
		},
		FilesToTransferCurrentNum: 0,
		CurrentFileChunkCount:     4,
		receiveChunks:             newReceiveChunkTracker(fileSize, chunkSize),
	}
	receiver.FilesHasFinished = make(map[int]struct{})
	receiver.setConnection(0, comm.New(ctrlRecv))

	f, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(fileSize))
	receiver.CurrentFile = f

	attempt := newTailcatTestAttempt(receiver.connection(0))
	attempt.addDataPath(&dataPath{PathID: "p0", Conns: []*comm.Comm{comm.New(p0Recv)}})
	attempt.addDataPath(&dataPath{PathID: "p1", Conns: []*comm.Comm{comm.New(p1Recv)}})

	c0 := attempt.multipathPaths["p0"].Conns[0]
	c1 := attempt.multipathPaths["p1"].Conns[0]
	attempt.dataWorkers.Add(2)
	go func() { defer attempt.dataWorkers.Done(); receiver.receiveData(0, c0, attempt) }()
	go func() { defer attempt.dataWorkers.Done(); receiver.receiveData(1, c1, attempt) }()

	// Observe control channel messages emitted by receiver (TypeMultipathPathDrop + TypeCloseSender).
	ctrlMsgs := make(chan message.Message, 8)
	go func() {
		ctrlComm := comm.New(ctrlPeer)
		for {
			raw, recvErr := ctrlComm.Receive()
			if recvErr != nil {
				return
			}
			m, decErr := message.Decode(key, raw)
			if decErr == nil {
				ctrlMsgs <- m
			}
		}
	}()

	sendEncryptedChunk := func(conn net.Conn, idx int) {
		pos := int64(idx) * chunkSize
		plain := make([]byte, 8+chunkSize)
		binary.LittleEndian.PutUint64(plain[:8], uint64(pos))
		copy(plain[8:], wantData[pos:pos+chunkSize])
		enc, encErr := crypt.EncryptAEADTo(nil, plain, aead)
		require.NoError(t, encErr)
		require.NoError(t, comm.New(conn).Send(enc))
	}

	// Send chunks 0 & 1 on p0, then duplicate BOTH on p1.
	sendEncryptedChunk(p0Send, 0)
	sendEncryptedChunk(p0Send, 1)
	sendEncryptedChunk(p1Send, 0)
	sendEncryptedChunk(p1Send, 1)

	// Wait briefly until both paths processed duplicates.
	require.Eventually(t, func() bool {
		receiver.receiveMutex.Lock()
		defer receiver.receiveMutex.Unlock()
		return receiver.TotalChunksTransferred == 2
	}, 2*time.Second, 5*time.Millisecond)

	receiver.receiveMutex.Lock()
	assert.Equal(t, 2, receiver.TotalChunksTransferred, "duplicate chunks must not increment TotalChunksTransferred")
	assert.Equal(t, 2*chunkSize, receiver.TotalSent, "duplicate chunks must not inflate TotalSent")
	receiver.receiveMutex.Unlock()

	// Inject garbage failing AEAD decryption onto p1.
	require.NoError(t, comm.New(p1Send).Send(bytes.Repeat([]byte{0xba}, 64)))

	// Expect TypeMultipathPathDrop for p1, NOT attempt failure.
	select {
	case m := <-ctrlMsgs:
		assert.Equal(t, message.TypeMultipathPathDrop, m.Type)
		assert.Equal(t, "p1", m.Message)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for TypeMultipathPathDrop on AEAD corruption")
	}
	select {
	case attemptErr := <-attempt.errc:
		t.Fatalf("unexpected transfer failure when only p1 had AEAD corruption: %v", attemptErr)
	default:
	}

	// Complete transfer on p0 (with a duplicate chunk 2 as well).
	sendEncryptedChunk(p0Send, 2)
	sendEncryptedChunk(p0Send, 2)
	sendEncryptedChunk(p0Send, 3)

	select {
	case m := <-ctrlMsgs:
		assert.Equal(t, message.TypeCloseSender, m.Type)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for TypeCloseSender after deduplicated transfer completion")
	}

	gotBytes, err := os.ReadFile(outPath)
	require.NoError(t, err)
	assert.Equal(t, sha256.Sum256(wantData), sha256.Sum256(gotBytes))
	p0Send.Close()
	attempt.dataWorkers.Wait()
}

func TestPhase3SurvivesOneAndTwoRelayKillsMidTransfer(t *testing.T) {
	for _, killCount := range []int{1, 2} {
		name := fmt.Sprintf("kill_%d_of_3_relays", killCount)
		t.Run(name, func(t *testing.T) {
			rootCtx, rootCancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer rootCancel()

			r1Ctx, r1Cancel := context.WithCancel(rootCtx)
			defer r1Cancel()
			r2Ctx, r2Cancel := context.WithCancel(rootCtx)
			defer r2Cancel()
			r3Ctx, r3Cancel := context.WithCancel(rootCtx)
			defer r3Cancel()

			r1 := startObservedRelay(t, r1Ctx, "pass123")
			r2 := startObservedRelay(t, r2Ctx, "pass123")
			r3 := startObservedRelay(t, r3Ctx, "pass123")

			const fileSize = 16 * 1024 * 1024 // 16 MiB
			srcDir := t.TempDir()
			dstDir := t.TempDir()
			srcPath := filepath.Join(srcDir, "heal.bin")
			data := make([]byte, fileSize)
			for i := range data {
				data[i] = byte((i*41 + 13) & 0xff)
			}
			wantSum := sha256.Sum256(data)
			require.NoError(t, os.WriteFile(srcPath, data, 0o600))

			filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{srcPath}, false, false, nil)
			require.NoError(t, err)

			secret := fmt.Sprintf("phase3-kill-%d-%d", killCount, time.Now().UnixNano())
			pool := []string{r1.addr, r2.addr, r3.addr}

			sender, err := newTestClient(Options{
				IsSender:       true,
				SharedSecret:   secret,
				RelayAddress:   r1.addr,
				RelayPool:      append([]string(nil), pool...),
				RelayPassword:  "pass123",
				Transport:      TransportRelay,
				NoCompress:     true,
				NoPrompt:       true,
				DisableLocal:   true,
				Overwrite:      true,
				ThrottleUpload: "6m",
				Curve:          "p256",
			})
			require.NoError(t, err)
			receiver, err := newTestClient(Options{
				IsSender:      false,
				SharedSecret:  secret,
				RelayAddress:  r1.addr,
				RelayPool:     append([]string(nil), pool...),
				RelayPassword: "pass123",
				NoPrompt:      true,
				DisableLocal:  true,
				Overwrite:     true,
				OutDir:        dstDir,
				Curve:         "p256",
			})
			require.NoError(t, err)

			errCh := make(chan error, 2)
			go func() { errCh <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
			time.Sleep(100 * time.Millisecond)
			go func() { errCh <- receiver.Receive() }()

			// Wait until all 3 relays have actively begun forwarding chunks, then kill R2 (and R3).
			require.Eventually(t, func() bool {
				return r1.readBytes.Load() > 512<<10 &&
					r2.readBytes.Load() > 512<<10 &&
					r3.readBytes.Load() > 512<<10
			}, 10*time.Second, 10*time.Millisecond, "all 3 relays should start carrying data before fault injection")

			r2BytesAtKill := r2.readBytes.Load()
			r2Cancel()

			if killCount >= 2 {
				time.Sleep(150 * time.Millisecond)
				r3Cancel()
			}

			for range 2 {
				select {
				case transferErr := <-errCh:
					require.NoError(t, transferErr)
				case <-time.After(35 * time.Second):
					t.Fatalf("transfer did not finish after killing %d relays", killCount)
				}
			}

			gotBytes, err := os.ReadFile(filepath.Join(dstDir, "heal.bin"))
			require.NoError(t, err)
			assert.Equal(t, wantSum, sha256.Sum256(gotBytes), "recovered file SHA-256 mismatch")
			assert.Less(t, r2BytesAtKill, int64(fileSize-1024*1024), "R2 was killed mid-transfer, not at EOF")
			t.Logf("%s succeeded seamlessly (R1=%d, R2_at_kill=%d, R3_final=%d bytes)",
				name, r1.readBytes.Load(), r2BytesAtKill, r3.readBytes.Load())
		})
	}
}

type corruptingConn struct {
	net.Conn
	corrupt   *atomic.Bool
	corrupted *atomic.Bool
}

func (c *corruptingConn) Write(b []byte) (int, error) {
	if c.corrupt.Load() && len(b) > 1024 && c.corrupted.CompareAndSwap(false, true) {
		tampered := append([]byte(nil), b...)
		tampered[len(tampered)-1] ^= 0xff
		return c.Conn.Write(tampered)
	}
	return c.Conn.Write(b)
}

type corruptingListener struct {
	net.Listener
	readBytes *atomic.Int64
	corrupt   *atomic.Bool
	corrupted *atomic.Bool
}

func (l *corruptingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &countingConn{
		Conn:      &corruptingConn{Conn: conn, corrupt: l.corrupt, corrupted: l.corrupted},
		readBytes: l.readBytes,
	}, nil
}

func startCorruptibleDataRelay(t *testing.T, ctx context.Context, password string) (relay *observedRelay, triggerCorrupt func(), didCorrupt *atomic.Bool) {
	t.Helper()
	var armed atomic.Bool
	didCorrupt = &atomic.Bool{}
	relay = startCustomObservedRelay(t, ctx, password, func(raw net.Listener, obs *observedRelay) net.Listener {
		return &corruptingListener{Listener: raw, readBytes: &obs.readBytes, corrupt: &armed, corrupted: didCorrupt}
	})
	return relay, func() { armed.Store(true) }, didCorrupt
}

func TestPhase3CorruptRelayAEADGarbageIsolatedAndRecovered(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	r1 := startObservedRelay(t, ctx, "pass123")
	r2, armCorrupt, didCorrupt := startCorruptibleDataRelay(t, ctx, "pass123")
	r3 := startObservedRelay(t, ctx, "pass123")

	const fileSize = 12 * 1024 * 1024 // 12 MiB
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcPath := filepath.Join(srcDir, "corrupt_recover.bin")
	data := make([]byte, fileSize)
	for i := range data {
		data[i] = byte((i*53 + 9) & 0xff)
	}
	wantSum := sha256.Sum256(data)
	require.NoError(t, os.WriteFile(srcPath, data, 0o600))

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{srcPath}, false, false, nil)
	require.NoError(t, err)

	secret := fmt.Sprintf("phase3-corrupt-%d", time.Now().UnixNano())
	pool := []string{r1.addr, r2.addr, r3.addr}

	sender, err := newTestClient(Options{
		IsSender:       true,
		SharedSecret:   secret,
		RelayAddress:   r1.addr,
		RelayPool:      append([]string(nil), pool...),
		RelayPassword:  "pass123",
		Transport:      TransportRelay,
		NoCompress:     true,
		NoPrompt:       true,
		DisableLocal:   true,
		Overwrite:      true,
		ThrottleUpload: "6m",
		Curve:          "p256",
	})
	require.NoError(t, err)
	receiver, err := newTestClient(Options{
		IsSender:      false,
		SharedSecret:  secret,
		RelayAddress:  r1.addr,
		RelayPool:     append([]string(nil), pool...),
		RelayPassword: "pass123",
		NoPrompt:      true,
		DisableLocal:  true,
		Overwrite:     true,
		OutDir:        dstDir,
		Curve:         "p256",
	})
	require.NoError(t, err)

	errCh := make(chan error, 2)
	go func() { errCh <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	time.Sleep(100 * time.Millisecond)
	go func() { errCh <- receiver.Receive() }()

	require.Eventually(t, func() bool {
		return r2.readBytes.Load() > 256<<10
	}, 10*time.Second, 10*time.Millisecond)
	armCorrupt()

	for range 2 {
		select {
		case transferErr := <-errCh:
			require.NoError(t, transferErr)
		case <-time.After(35 * time.Second):
			t.Fatal("transfer timed out after corrupt relay fault injection")
		}
	}

	assert.True(t, didCorrupt.Load(), "corrupt byte fault should have triggered during R2 forwarding")
	gotBytes, err := os.ReadFile(filepath.Join(dstDir, "corrupt_recover.bin"))
	require.NoError(t, err)
	assert.Equal(t, wantSum, sha256.Sum256(gotBytes), "file corrupted despite AEAD isolation")
}
