package croc

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPhase4ControlSyncHandlesMissedCloseAndPathReconciliation(t *testing.T) {
	t.Run("reconciles_paths_and_sender_handles_missed_close_sender", func(t *testing.T) {
		senderCtrl, peerCtrl := net.Pipe()
		defer senderCtrl.Close()
		defer peerCtrl.Close()

		key := bytes.Repeat([]byte{0x21}, 32)
		sender := &Client{
			Options:                   Options{IsSender: true},
			Key:                       append([]byte(nil), key...),
			FilesToTransferCurrentNum: 0,
			stop:                      newStop(context.Background()),
		}
		sender.updateLifecycle(func(state *transferLifecycle) {
			state.ChannelSecured = true
			state.FileTransferred = true
			state.RecipientRequested = true
		})
		sender.setConnection(0, comm.New(senderCtrl))

		attempt := newTailcatTestAttempt(sender.connection(0))
		attempt.addDataPath(&dataPath{PathID: "p0"})
		attempt.addDataPath(&dataPath{PathID: "p1"})
		attempt.addDataPath(&dataPath{PathID: "p2"})

		peerMsgs := make(chan message.Message, 1)
		go func() {
			raw, err := comm.New(peerCtrl).Receive()
			if err != nil {
				return
			}
			m, decErr := message.Decode(key, raw)
			if decErr == nil {
				peerMsgs <- m
			}
		}()

		syncPayload, err := json.Marshal(ControlSync{
			ActivePaths: []string{"p1", "p2"}, // p0 was dropped by peer
			FileIndex:   0,
			FileDone:    true,
		})
		require.NoError(t, err)

		done, err := sender.processControlSync(message.Message{
			Type:  message.TypeControlSync,
			Bytes: syncPayload,
		}, attempt)
		require.NoError(t, err)
		assert.False(t, done)
		assert.Equal(t, []string{"p1", "p2"}, attempt.activeDataPathIDs())

		state := sender.lifecycleSnapshot()
		assert.False(t, state.FileTransferred)
		assert.False(t, state.RecipientRequested)

		select {
		case reply := <-peerMsgs:
			assert.Equal(t, message.TypeCloseRecipient, reply.Type)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for TypeCloseRecipient after ControlSync")
		}
	})

	t.Run("receiver_advances_if_close_recipient_lost", func(t *testing.T) {
		receiver := &Client{
			Options:                   Options{IsSender: false},
			CurrentFileIsClosed:       true,
			FilesToTransferCurrentNum: 0,
			receiveMutex:              &sync.Mutex{},
			stop:                      newStop(context.Background()),
		}
		receiver.updateLifecycle(func(state *transferLifecycle) {
			state.ChannelSecured = true
			state.FileInfoTransferred = true
			state.FileTransferred = true
			state.RecipientRequested = true
		})
		attempt := newTailcatTestAttempt(nil)

		syncPayload, err := json.Marshal(ControlSync{
			ActivePaths: []string{"p1"},
			FileIndex:   0,
			FileDone:    true,
		})
		require.NoError(t, err)

		done, err := receiver.processControlSync(message.Message{
			Type:  message.TypeControlSync,
			Bytes: syncPayload,
		}, attempt)
		require.NoError(t, err)
		assert.False(t, done)
		state := receiver.lifecycleSnapshot()
		assert.False(t, state.FileTransferred)
		assert.False(t, state.RecipientRequested)
	})
}

func runMidSessionControlFailoverScenario(t *testing.T, name string, fileSize int, throttle string, injectFaults func(t *testing.T, relays []*observedRelay, cancels []context.CancelFunc, sender, receiver *Client)) {
	t.Helper()
	rootCtx, rootCancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer rootCancel()

	relays := make([]*observedRelay, 3)
	cancels := make([]context.CancelFunc, 3)
	pool := make([]string, 3)
	for i := range 3 {
		rCtx, rCancel := context.WithCancel(rootCtx)
		defer rCancel()
		cancels[i] = rCancel
		relays[i] = startObservedRelay(t, rCtx, "pass123")
		pool[i] = relays[i].addr
	}

	srcDir := t.TempDir()
	dstDir := t.TempDir()
	srcPath := filepath.Join(srcDir, "chaos.bin")
	data := make([]byte, fileSize)
	for i := range data {
		data[i] = byte((i*61 + 29) & 0xff)
	}
	wantSum := sha256.Sum256(data)
	require.NoError(t, os.WriteFile(srcPath, data, 0o600))

	filesInfo, emptyFolders, totalFolders, err := GetFilesInfo([]string{srcPath}, false, false, nil)
	require.NoError(t, err)

	secret := fmt.Sprintf("phase4-%s-%d", name, time.Now().UnixNano())
	sender, err := newTestClient(Options{
		IsSender:       true,
		SharedSecret:   secret,
		RelayAddress:   pool[0],
		RelayPool:      append([]string(nil), pool...),
		RelayPassword:  "pass123",
		Transport:      TransportRelay,
		NoCompress:     true,
		NoPrompt:       true,
		DisableLocal:   true,
		Overwrite:      true,
		ThrottleUpload: throttle,
		Curve:          "p256",
	})
	require.NoError(t, err)
	sender.orderedDialTimeoutOverride = 400 * time.Millisecond

	receiver, err := newTestClient(Options{
		IsSender:      false,
		SharedSecret:  secret,
		RelayAddress:  pool[0],
		RelayPool:     append([]string(nil), pool...),
		RelayPassword: "pass123",
		NoPrompt:      true,
		DisableLocal:  true,
		Overwrite:     true,
		OutDir:        dstDir,
		Curve:         "p256",
	})
	require.NoError(t, err)
	receiver.orderedDialTimeoutOverride = 400 * time.Millisecond

	errCh := make(chan error, 2)
	go func() { errCh <- sender.Send(filesInfo, emptyFolders, totalFolders) }()
	time.Sleep(100 * time.Millisecond)
	go func() { errCh <- receiver.Receive() }()

	// Wait until all 3 relays actively forward payload data before starting fault injection.
	require.Eventually(t, func() bool {
		for _, r := range relays {
			if r.readBytes.Load() <= 256<<10 {
				return false
			}
		}
		return true
	}, 12*time.Second, 10*time.Millisecond, "all 3 relays should start forwarding data before fault injection")

	injectFaults(t, relays, cancels, sender, receiver)

	for range 2 {
		select {
		case transferErr := <-errCh:
			require.NoError(t, transferErr)
		case <-time.After(40 * time.Second):
			t.Fatalf("%s: transfer timed out", name)
		}
	}

	gotBytes, err := os.ReadFile(filepath.Join(dstDir, "chaos.bin"))
	require.NoError(t, err)
	assert.Equal(t, wantSum, sha256.Sum256(gotBytes), "%s: SHA-256 mismatch", name)
}

func TestPhase4MidSessionControlFailoverPrimaryRelayKilled(t *testing.T) {
	var finalSenderCtrl, finalReceiverCtrl string
	runMidSessionControlFailoverScenario(
		t,
		"kill_r1_ctrl",
		16*1024*1024,
		"6m",
		func(t *testing.T, relays []*observedRelay, cancels []context.CancelFunc, sender, receiver *Client) {
			// Kill R1 (hosts primary control channel + p0 data path) mid-transfer.
			cancels[0]()
			require.Eventually(t, func() bool {
				sCtrl, _ := sender.currentRelayControlRoute()
				rCtrl, _ := receiver.currentRelayControlRoute()
				finalSenderCtrl, finalReceiverCtrl = sCtrl, rCtrl
				return sCtrl == relays[1].addr && rCtrl == relays[1].addr
			}, 5*time.Second, 20*time.Millisecond, "control channel did not migrate from R1 to R2 mid-session")
			t.Logf("control migrated mid-session from %s to R2=%s (sender=%s, receiver=%s)",
				relays[0].addr, relays[1].addr, finalSenderCtrl, finalReceiverCtrl)
		},
	)
}

func TestPhase4RandomizedChaosThreeRelaysWithThrottle(t *testing.T) {
	cases := []struct {
		name      string
		seed      int64
		sequence  func(t *testing.T, rng *rand.Rand, relays []*observedRelay, cancels []context.CancelFunc, sender, receiver *Client)
	}{
		{
			name: "kill_r1_control_then_kill_r3_backup_data",
			seed: 42,
			sequence: func(t *testing.T, rng *rand.Rand, relays []*observedRelay, cancels []context.CancelFunc, sender, receiver *Client) {
				// Step 1: kill R1 control+p0 -> control moves to R2, data uses R2+R3.
				cancels[0]()
				require.Eventually(t, func() bool {
					sCtrl, _ := sender.currentRelayControlRoute()
					rCtrl, _ := receiver.currentRelayControlRoute()
					return sCtrl == relays[1].addr && rCtrl == relays[1].addr
				}, 5*time.Second, 20*time.Millisecond)

				// Random jitter while R2+R3 stream, then kill R3 (p2) -> R2 finishes solo.
				time.Sleep(time.Duration(80+rng.Intn(120)) * time.Millisecond)
				cancels[2]()
			},
		},
		{
			name: "kill_r2_data_then_kill_r1_control_skips_to_r3",
			seed: 99,
			sequence: func(t *testing.T, rng *rand.Rand, relays []*observedRelay, cancels []context.CancelFunc, sender, receiver *Client) {
				// Step 1: kill R2 (p1) -> R1+R3 continue transferring.
				cancels[1]()
				time.Sleep(time.Duration(100+rng.Intn(150)) * time.Millisecond)

				// Step 2: kill R1 (ctrl+p0) -> control skips dead R2 and lands on R3 while p2 finishes transfer.
				cancels[0]()
				require.Eventually(t, func() bool {
					sCtrl, _ := sender.currentRelayControlRoute()
					rCtrl, _ := receiver.currentRelayControlRoute()
					return sCtrl == relays[2].addr && rCtrl == relays[2].addr
				}, 5*time.Second, 20*time.Millisecond)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(tc.seed))
			runMidSessionControlFailoverScenario(
				t,
				tc.name,
				14*1024*1024,
				"5m",
				func(t *testing.T, relays []*observedRelay, cancels []context.CancelFunc, sender, receiver *Client) {
					tc.sequence(t, rng, relays, cancels, sender, receiver)
				},
			)
		})
	}
}

func TestPhase4WebOracleRankRelaysMatchesGo(t *testing.T) {
	oracleDir := filepath.Join("..", "..", "web", "testdata", "oracle")
	oracleBin := filepath.Join(t.TempDir(), "oracle")
	buildCmd := exec.Command("go", "build", "-o", oracleBin, ".")
	buildCmd.Dir = oracleDir
	out, err := buildCmd.CombinedOutput()
	require.NoError(t, err, "build web oracle failed: %s", string(out))

	cmd := exec.Command(oracleBin)
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer cmd.Process.Kill()

	pool := []string{
		"1.getcroc.com:9009",
		"2.getcroc.com:9009",
		"3.getcroc.com:9009",
		"4.getcroc.com:9009",
	}
	scanner := bufio.NewScanner(stdout)
	for _, code := range []string{"abc-def-ghi", "你好-世界", "apple-yo-yo-zebra", "1234-abcd"} {
		want, err := codephrase.RankRelays(code, pool)
		require.NoError(t, err)
		reqBytes, err := json.Marshal(map[string]any{
			"Method": "rankRelays",
			"Code":   code,
			"Relays": pool,
		})
		require.NoError(t, err)
		_, err = stdin.Write(append(reqBytes, '\n'))
		require.NoError(t, err)
		require.True(t, scanner.Scan(), "expected response line from oracle")
		var resp struct {
			Result []string `json:"result"`
			Error  string   `json:"error"`
		}
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &resp))
		require.Empty(t, resp.Error)
		assert.Equal(t, want, resp.Result)
	}
	_ = stdin.Close()
	_ = cmd.Wait()
}
