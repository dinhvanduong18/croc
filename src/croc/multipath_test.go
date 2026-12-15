package croc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/publicrelay"
	"github.com/schollz/croc/v11/src/tailcattransport"
	"github.com/schollz/croc/v11/src/tcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingConn struct {
	net.Conn
	readBytes *atomic.Int64
}

func (c *countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.readBytes.Add(int64(n))
	}
	return n, err
}

type countingListener struct {
	net.Listener
	readBytes *atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &countingConn{Conn: conn, readBytes: l.readBytes}, nil
}

type observedRelay struct {
	addr        string
	dataAddr    string
	pairedRooms atomic.Int64
	readBytes   atomic.Int64
}

func startObservedRelay(t *testing.T, ctx context.Context, password string) *observedRelay {
	return startCustomObservedRelay(t, ctx, password, nil)
}

func startCustomObservedRelay(t *testing.T, ctx context.Context, password string, wrapData func(net.Listener, *observedRelay) net.Listener) *observedRelay {
	t.Helper()
	ctrlRaw, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dataRaw, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		_ = ctrlRaw.Close()
		t.Fatal(err)
	}
	_, dataPort, err := net.SplitHostPort(dataRaw.Addr().String())
	if err != nil {
		_ = ctrlRaw.Close()
		_ = dataRaw.Close()
		t.Fatal(err)
	}

	relay := &observedRelay{
		addr:     ctrlRaw.Addr().String(),
		dataAddr: dataRaw.Addr().String(),
	}
	ctrlLn := &countingListener{Listener: ctrlRaw, readBytes: &relay.readBytes}
	var dataLn net.Listener = &countingListener{Listener: dataRaw, readBytes: &relay.readBytes}
	if wrapData != nil {
		dataLn = wrapData(dataRaw, relay)
	}

	go func() {
		_ = tcp.RunWithListener(
			dataLn,
			password,
			tcp.WithCtx(ctx),
			tcp.WithLogLevel("error"),
			tcp.WithRoomPairedCallback(func() { relay.pairedRooms.Add(1) }),
		)
	}()
	go func() {
		_ = tcp.RunWithListener(
			ctrlLn,
			password,
			tcp.WithCtx(ctx),
			tcp.WithLogLevel("error"),
			tcp.WithBanner(dataPort),
			tcp.WithRoomPairedCallback(func() { relay.pairedRooms.Add(1) }),
		)
	}()
	return relay
}

func TestMultipathCandidateSelectionPrefersDistinctOperators(t *testing.T) {
	c := &Client{
		Options: Options{
			RelayAddress: "10.0.0.1:9009",
			RelayPool: []string{
				"10.0.0.1:9009",
				"10.0.0.2:9009",
				"10.0.0.3:9009",
				"10.0.0.4:9009",
			},
		},
		relayNodes: []publicrelay.Node{
			{ID: "r1", Address: "10.0.0.1:9009", Operator: "op-a"},
			{ID: "r2", Address: "10.0.0.2:9009", Operator: "op-a"},
			{ID: "r3", Address: "10.0.0.3:9009", Operator: "op-b"},
			{ID: "r4", Address: "10.0.0.4:9009", Operator: "op-c"},
		},
	}

	got := c.multipathRelayCandidates()
	require.Len(t, got, 3)
	assert.Equal(t, []string{"10.0.0.1:9009", "10.0.0.3:9009", "10.0.0.4:9009"},
		[]string{got[0].address, got[1].address, got[2].address})
}

func TestMultipathEligibilityAndFeatureFlags(t *testing.T) {
	sender := &Client{
		Options: Options{
			IsSender:     true,
			Transport:    TransportRelay,
			RelayAddress: "127.0.0.1:9009",
			RelayPool:    []string{"127.0.0.1:9009", "127.0.0.1:9109"},
		},
		peerMultipathRelay: true,
	}
	sender.tailcat.transferBytes.Store(defaultMultipathMinBytes)
	assert.True(t, sender.multipathEligible())
	features := sender.pakeFeatures()
	assert.True(t, supportsFeature(features, multipathRelayFeature))
	assert.True(t, supportsFeature(features, multipathRelayActiveFeature))

	// Smaller than default 8 MiB threshold disables multipath.
	sender.tailcat.transferBytes.Store(defaultMultipathMinBytes - 1)
	assert.False(t, sender.multipathEligible())
	assert.False(t, supportsFeature(sender.pakeFeatures(), multipathRelayActiveFeature))

	// Restore >= 8 MiB, but LAN direct route disables multipath.
	sender.tailcat.transferBytes.Store(defaultMultipathMinBytes)
	sender.setRelayControlRoute("127.0.0.1:9009", "", true)
	assert.False(t, sender.multipathEligible())

	// Remote route but OnlyLocal disables multipath.
	sender.setRelayControlRoute("127.0.0.1:9009", "", false)
	sender.Options.OnlyLocal = true
	assert.False(t, sender.multipathEligible())

	// Non-multipath legacy peer disables multipath.
	sender.Options.OnlyLocal = false
	sender.peerMultipathRelay = false
	assert.False(t, sender.multipathEligible())
	assert.False(t, supportsFeature(sender.pakeFeatures(), multipathRelayActiveFeature))
}

func TestMultipathRejectsUnauthorizedRelayOffer(t *testing.T) {
	receiver := &Client{
		Options: Options{
			IsSender:     false,
			RoomName:     "room-auth",
			RelayAddress: "127.0.0.1:9009",
			RelayPool:    []string{"127.0.0.1:9009", "127.0.0.1:9109"},
		},
		Key:                bytes.Repeat([]byte{0x42}, 32),
		peerMultipathRelay: true,
	}
	attempt := &transferAttemptState{errc: make(chan error, 1)}

	payload, err := json.Marshal(MultipathOffer{
		Paths: []MultipathPathSpec{
			{PathID: "p0", RelayAddr: "198.51.100.42:9009", Connections: 2},
		},
	})
	require.NoError(t, err)

	err = receiver.processMultipathOffer(message.Message{
		Type:  message.TypeMultipathOffer,
		Bytes: payload,
	}, attempt)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no authorized relay addresses")

	// Reject malformed duplicate path IDs as well.
	receiver.multipathOfferReceived = false
	dupPayload, err := json.Marshal(MultipathOffer{
		Paths: []MultipathPathSpec{
			{PathID: "p0", RelayAddr: "127.0.0.1:9009", Connections: 2},
			{PathID: "p0", RelayAddr: "127.0.0.1:9109", Connections: 2},
		},
	})
	require.NoError(t, err)
	err = receiver.processMultipathOffer(message.Message{
		Type:  message.TypeMultipathOffer,
		Bytes: dupPayload,
	}, attempt)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate path_id")
}

func TestMultipathBackwardCompatibilityWithLegacyPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	r1 := startObservedRelay(t, ctx, "pass123")
	r2 := startObservedRelay(t, ctx, "pass123")
	r3 := startObservedRelay(t, ctx, "pass123")

	// Unit guard: PAKE from a legacy peer without multipath-relay-v1 leaves
	// sender single-relay even when transferBytes >= 8 MiB and 3 relays exist.
	senderCtrl, legacyPeerCtrl := net.Pipe()
	defer senderCtrl.Close()
	defer legacyPeerCtrl.Close()
	legacyCheck, err := New(Options{
		IsSender:      true,
		SharedSecret:  "legacy-unit-test",
		RoomName:      "legacy-unit-room",
		RelayAddress:  r1.addr,
		RelayPool:     []string{r1.addr, r2.addr, r3.addr},
		RelayPassword: "pass123",
		DisableLocal:  true,
		Transport:     TransportRelay,
		Curve:         "p256",
	})
	require.NoError(t, err)
	legacyCheck.Key = nil
	legacyCheck.pakePassphrase = "pass123"
	legacyCheck.setConnection(0, comm.New(senderCtrl))
	legacyCheck.setRelayControlRoute(r1.addr, "", false)
	legacyCheck.tailcat.transferBytes.Store(defaultMultipathMinBytes)

	legacyInit, err := pakekey.Init([]byte("pass123"), 0, "p256", pakekey.PurposeTransfer, "legacy-unit-room")
	require.NoError(t, err)
	legacyAttempt := newTailcatTestAttempt(legacyCheck.connection(0))
	replyCh := make(chan message.Message, 1)
	go func() {
		raw, recvErr := comm.New(legacyPeerCtrl).Receive()
		if recvErr != nil {
			return
		}
		reply, decErr := message.Decode(nil, raw)
		if decErr == nil {
			replyCh <- reply
		}
	}()
	require.NoError(t, legacyCheck.processMessagePake(message.Message{
		Type:     message.TypePAKE,
		Version:  pakekey.ProtocolVersion,
		Bytes:    legacyInit.Bytes(),
		Bytes2:   []byte("p256"),
		Features: []string{inlinePeerMetadataFeature}, // omits multipath-relay-v1
	}, legacyAttempt))
	select {
	case reply := <-replyCh:
		assert.False(t, legacyCheck.peerMultipathRelay)
		assert.False(t, legacyCheck.multipathEligible())
		assert.False(t, supportsFeature(reply.Features, multipathRelayActiveFeature))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for legacy PAKE reply")
	}

	// End-to-end below-threshold transfer (64 KiB < 8 MiB) over 3-relay pool must
	// keep all traffic on the single control relay (r2/r3 pairedRooms == 0).
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcPath := filepath.Join(srcDir, "small.bin")
	payload := bytes.Repeat([]byte("legacy-single-relay-path-"), 2600)
	require.NoError(t, os.WriteFile(srcPath, payload, 0o600))

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{srcPath}, false, false, nil)
	require.NoError(t, err)

	secret := fmt.Sprintf("phase2-legacy-small-%d", time.Now().UnixNano())
	pool := []string{r1.addr, r2.addr, r3.addr}
	sender, err := newTestClient(Options{
		IsSender:      true,
		SharedSecret:  secret,
		RelayAddress:  r1.addr,
		RelayPool:     append([]string(nil), pool...),
		RelayPassword: "pass123",
		Transport:     TransportRelay,
		NoPrompt:      true,
		DisableLocal:  true,
		Overwrite:     true,
		Curve:         "siec",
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
		Curve:         "siec",
	})
	require.NoError(t, err)

	errCh := make(chan error, 2)
	go func() { errCh <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	time.Sleep(100 * time.Millisecond)
	go func() { errCh <- receiver.Receive() }()
	for range 2 {
		require.NoError(t, <-errCh)
	}

	got, err := os.ReadFile(filepath.Join(dstDir, "small.bin"))
	require.NoError(t, err)
	assert.Equal(t, payload, got)
	assert.Equal(t, int64(0), r2.pairedRooms.Load(), "small transfer should remain single-relay without dialing r2")
	assert.Equal(t, int64(0), r3.pairedRooms.Load(), "small transfer should remain single-relay without dialing r3")
}

func TestMultipathFiftyMiBParallelTransferAcrossThreeRelays(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	r1 := startObservedRelay(t, ctx, "pass123")
	r2 := startObservedRelay(t, ctx, "pass123")
	r3 := startObservedRelay(t, ctx, "pass123")

	const fileSize = 50 * 1024 * 1024 // 50 MiB per Phase 2 acceptance criteria
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcPath := filepath.Join(srcDir, "payload50m.bin")

	data := make([]byte, fileSize)
	for i := range data {
		data[i] = byte((i*31 + 17) & 0xff)
	}
	wantSum := sha256.Sum256(data)
	require.NoError(t, os.WriteFile(srcPath, data, 0o600))

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{srcPath}, false, false, nil)
	require.NoError(t, err)

	secret := fmt.Sprintf("phase2-50m-multipath-%d", time.Now().UnixNano())
	pool := []string{r1.addr, r2.addr, r3.addr}

	sender, err := newTestClient(Options{
		IsSender:      true,
		SharedSecret:  secret,
		RelayAddress:  r1.addr,
		RelayPool:     append([]string(nil), pool...),
		RelayPassword: "pass123",
		Transport:     TransportRelay,
		NoCompress:    true,
		NoPrompt:      true,
		DisableLocal:  true,
		Overwrite:     true,
		Curve:         "p256",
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
	for range 2 {
		select {
		case transferErr := <-errCh:
			require.NoError(t, transferErr)
		case <-time.After(40 * time.Second):
			t.Fatal("50 MiB multipath transfer timed out")
		}
	}

	gotBytes, err := os.ReadFile(filepath.Join(dstDir, "payload50m.bin"))
	require.NoError(t, err)
	gotSum := sha256.Sum256(gotBytes)
	assert.Equal(t, wantSum, gotSum, "50 MiB transferred file SHA-256 mismatch")

	// Control room (1) + multipath sub-rooms (2) on R1, and 2 sub-rooms each on R2 & R3.
	assert.GreaterOrEqual(t, r1.pairedRooms.Load(), int64(3), "relay 1 should pair control + 2 sub-rooms")
	assert.GreaterOrEqual(t, r2.pairedRooms.Load(), int64(2), "relay 2 should pair 2 sub-rooms")
	assert.GreaterOrEqual(t, r3.pairedRooms.Load(), int64(2), "relay 3 should pair 2 sub-rooms")

	// Each relay carries only part of the traffic (< 45 MiB each, > 1 MiB each).
	b1 := r1.readBytes.Load()
	b2 := r2.readBytes.Load()
	b3 := r3.readBytes.Load()
	t.Logf("50 MiB multipath traffic split across relays: R1=%d bytes, R2=%d bytes, R3=%d bytes", b1, b2, b3)
	for name, n := range map[string]int64{"R1": b1, "R2": b2, "R3": b3} {
		assert.Greater(t, n, int64(1<<20), "%s carried too little multipath data", name)
		assert.Less(t, n, int64(45<<20), "%s carried too much of the 50 MiB transfer", name)
	}
	assert.GreaterOrEqual(t, b1+b2+b3, int64(fileSize))

	// Verify HKDF sub-room names derived for p0/p1/p2 are unlinkable 64-char hex strings.
	sessionKey := bytes.Repeat([]byte{0x91}, 32)
	r0, err := pakekey.DeriveSubRoom(sessionKey, secret, "p0", 0)
	require.NoError(t, err)
	r1Name, err := pakekey.DeriveSubRoom(sessionKey, secret, "p1", 0)
	require.NoError(t, err)
	r2Name, err := pakekey.DeriveSubRoom(sessionKey, secret, "p2", 0)
	require.NoError(t, err)
	assert.Len(t, r0, 64)
	assert.Len(t, r1Name, 64)
	assert.Len(t, r2Name, 64)
	assert.NotEqual(t, r0, r1Name)
	assert.NotEqual(t, r1Name, r2Name)
	assert.NotEqual(t, r0, r2Name)
	assert.False(t, strings.Contains(r0, secret))
}

func TestMultipathPartialRelayDownFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	r1 := startObservedRelay(t, ctx, "pass123")
	r2 := startObservedRelay(t, ctx, "pass123")
	r3Dead := closedLocalAddr(t)

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcPath := filepath.Join(srcDir, "partial.bin")
	payload := bytes.Repeat([]byte("partial-relay-multipath-"), 32000) // ~750 KiB
	wantSum := sha256.Sum256(payload)
	require.NoError(t, os.WriteFile(srcPath, payload, 0o600))

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{srcPath}, false, false, nil)
	require.NoError(t, err)

	secret := fmt.Sprintf("phase2-partial-relay-%d", time.Now().UnixNano())
	pool := []string{r1.addr, r2.addr, r3Dead}
	sender, err := newTestClient(Options{
		IsSender:      true,
		SharedSecret:  secret,
		RelayAddress:  r1.addr,
		RelayPool:     append([]string(nil), pool...),
		RelayPassword: "pass123",
		Transport:     TransportRelay,
		NoCompress:    true,
		NoPrompt:      true,
		DisableLocal:  true,
		Overwrite:     true,
		Curve:         "p256",
	})
	require.NoError(t, err)
	sender.multipathMinBytesOverride = 64 << 10
	sender.multipathDialTimeoutOverride = 400 * time.Millisecond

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
	receiver.multipathDialTimeoutOverride = 400 * time.Millisecond

	errCh := make(chan error, 2)
	go func() { errCh <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	time.Sleep(100 * time.Millisecond)
	go func() { errCh <- receiver.Receive() }()
	for range 2 {
		require.NoError(t, <-errCh)
	}

	gotBytes, err := os.ReadFile(filepath.Join(dstDir, "partial.bin"))
	require.NoError(t, err)
	assert.Equal(t, wantSum, sha256.Sum256(gotBytes))
	assert.GreaterOrEqual(t, r1.pairedRooms.Load(), int64(3))
	assert.GreaterOrEqual(t, r2.pairedRooms.Load(), int64(2))
}

func TestMultipathStagedTransportFallbackToMultipath(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	r1 := startObservedRelay(t, ctx, "pass123")
	r2 := startObservedRelay(t, ctx, "pass123")

	listenErr := errors.New("tailcat listen failed early")
	provider := &fakeTailcatTransport{
		available: true,
		listen: func(context.Context, []byte, tailcattransport.PathEvent) (tailcatDataListener, error) {
			return nil, listenErr
		},
	}

	senderCtrl, receiverCtrl := net.Pipe()
	defer senderCtrl.Close()
	defer receiverCtrl.Close()

	key := bytes.Repeat([]byte{0x33}, 32)
	pool := []string{r1.addr, r2.addr}
	sender, err := newClient(Options{
		IsSender:      true,
		SharedSecret:  "staged-mp-secret",
		RoomName:      "staged-mp-room",
		RelayAddress:  r1.addr,
		RelayPool:     append([]string(nil), pool...),
		RelayPassword: "pass123",
		Transport:     TransportAuto,
		NoPrompt:      true,
		DisableLocal:  true,
		Curve:         "p256",
	}, provider)
	require.NoError(t, err)
	sender.Key = append([]byte(nil), key...)
	sender.setConnection(0, comm.New(senderCtrl))
	sender.setRelayControlRoute(r1.addr, "", false)
	sender.peerMultipathRelay = true
	sender.peerStagedTransport = true
	sender.peerInlineMetadata = true
	sender.tailcat.peerCapable = true
	sender.tailcat.transferBytes.Store(autoTailcatThresholdBytes)
	sender.stagedRelayDelayOverride = 5 * time.Second
	sender.multipathConnsPerRelayOverride = 1

	receiver, err := newClient(Options{
		IsSender:      false,
		SharedSecret:  "staged-mp-secret",
		RoomName:      "staged-mp-room",
		RelayAddress:  r1.addr,
		RelayPool:     append([]string(nil), pool...),
		RelayPassword: "pass123",
		NoPrompt:      true,
		DisableLocal:  true,
		Curve:         "p256",
	}, provider)
	require.NoError(t, err)
	receiver.Key = append([]byte(nil), key...)
	receiver.setConnection(0, comm.New(receiverCtrl))
	receiver.setRelayControlRoute(r1.addr, "", false)
	receiver.peerMultipathRelay = true
	receiver.peerMultipathActive = true
	receiver.peerStagedTransport = true
	receiver.peerInlineMetadata = true
	receiver.tailcat.peerCapable = true

	senderAttempt := newTailcatTestAttempt(sender.connection(0))
	receiverAttempt := newTailcatTestAttempt(receiver.connection(0))

	errCh := make(chan error, 3)
	go func() {
		errCh <- sender.activateStagedTransportSender(senderAttempt)
	}()
	go func() {
		payload, recvErr := sender.connection(0).Receive()
		if recvErr != nil {
			errCh <- recvErr
			return
		}
		m, decErr := message.Decode(sender.Key, payload)
		if decErr != nil {
			errCh <- decErr
			return
		}
		if m.Type != message.TypeMultipathReady {
			errCh <- fmt.Errorf("expected multipath-ready on sender, got %s", m.Type)
			return
		}
		errCh <- sender.processMultipathReady(m, senderAttempt)
	}()
	go func() {
		for {
			payload, recvErr := receiver.connection(0).Receive()
			if recvErr != nil {
				errCh <- recvErr
				return
			}
			m, decErr := message.Decode(receiver.Key, payload)
			if decErr != nil {
				errCh <- decErr
				return
			}
			switch m.Type {
			case message.TypeTransportSelect:
				if procErr := receiver.processTransportSelect(m, receiverAttempt); procErr != nil {
					errCh <- procErr
					return
				}
			case message.TypeMultipathOffer:
				errCh <- receiver.processMultipathOffer(m, receiverAttempt)
				return
			default:
				errCh <- fmt.Errorf("unexpected message %s", m.Type)
				return
			}
		}
	}()

	for range 3 {
		select {
		case runErr := <-errCh:
			require.NoError(t, runErr)
		case <-time.After(6 * time.Second):
			t.Fatal("timed out waiting for staged Tailcat -> multipath fallback")
		}
	}
	assert.Equal(t, []string{"p0", "p1"}, senderAttempt.activeDataPathIDs())
	assert.Equal(t, []string{"p0", "p1"}, receiverAttempt.activeDataPathIDs())
	assert.Equal(t, int64(1), r1.pairedRooms.Load())
	assert.Equal(t, int64(1), r2.pairedRooms.Load())
}

func TestMultipathReadyBeforeOpenCompletesDoesNotFalseFail(t *testing.T) {
	sender := &Client{Options: Options{IsSender: true}}
	attempt := newTailcatTestAttempt(nil)

	readyPayload, err := json.Marshal(MultipathReady{Paths: []string{"p0", "p1"}})
	require.NoError(t, err)

	// Ready arrives while openMultipathDataPaths is still dialing -> must not error.
	require.NoError(t, sender.processMultipathReady(message.Message{
		Type:  message.TypeMultipathReady,
		Bytes: readyPayload,
	}, attempt))

	assert.True(t, attempt.addDataPath(&dataPath{PathID: "p0"}))
	assert.False(t, attempt.addDataPath(&dataPath{PathID: "p2"}))

	unready, noOverlap := attempt.completeMultipathOpen()
	assert.Empty(t, unready)
	assert.False(t, noOverlap)
	assert.Equal(t, []string{"p0"}, attempt.activeDataPathIDs())
}
