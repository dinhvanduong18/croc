package croc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/tcp"
)

const controlFailoverFeature = "ctrl-failover-v1"

// ControlSync reconciles active multipath paths and per-file completion flags
// after an in-session control relay migration.
type ControlSync struct {
	ActivePaths       []string `json:"active_paths,omitempty"`
	FileIndex         int      `json:"file_index"`
	FileDone          bool     `json:"file_done,omitempty"`
	TransferCompleted bool     `json:"transfer_completed,omitempty"`
}

func (a *transferAttemptState) getControl() *comm.Comm {
	if a == nil {
		return nil
	}
	a.controlMu.Lock()
	ctrl := a.control
	a.controlMu.Unlock()
	return ctrl
}

func (a *transferAttemptState) setControl(ctrl *comm.Comm) {
	if a == nil {
		return
	}
	a.controlMu.Lock()
	old := a.control
	a.control = ctrl
	a.controlMu.Unlock()
	if old != nil && old != ctrl {
		old.Close()
	}
}

func (a *transferAttemptState) closeControl() {
	if a == nil {
		return
	}
	a.controlMu.Lock()
	ctrl := a.control
	a.control = nil
	a.controlMu.Unlock()
	if ctrl != nil {
		ctrl.Close()
	}
}

func (c *Client) controlFailoverCandidates(failed map[string]struct{}) []string {
	raw := c.controlRelayCandidates()
	healthy := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, candidate := range raw {
		norm := normalizeRelayAddress(candidate)
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		if _, wasFailed := failed[norm]; !wasFailed {
			healthy = append(healthy, norm)
		}
	}
	return healthy
}

func (c *Client) canFailoverControlMidSession(attempt *transferAttemptState) bool {
	if c == nil || attempt == nil {
		return false
	}
	if !c.peerControlFailover || c.Options.OnlyLocal || len(c.Key) == 0 {
		return false
	}
	state := c.lifecycleSnapshot()
	if !state.ChannelSecured || state.Successful {
		return false
	}
	if c.ctxErr() != nil || (attempt.ctx != nil && attempt.ctx.Err() != nil) || len(attempt.errc) > 0 {
		return false
	}
	ctrlAddr, _ := c.currentRelayControlRoute()
	if c.relayControlRouteIsPeerToPeer(ctrlAddr) {
		return false
	}
	failed := map[string]struct{}{}
	if norm := normalizeRelayAddress(ctrlAddr); norm != "" {
		failed[norm] = struct{}{}
	}
	return len(c.controlFailoverCandidates(failed)) > 0
}

func (c *Client) failoverControlMidSession(attempt *transferAttemptState, failed map[string]struct{}, epoch int) (*comm.Comm, string, error) {
	candidates := c.controlFailoverCandidates(failed)
	if len(candidates) == 0 {
		return nil, "", fmt.Errorf("%w: no healthy backup control relays", ErrRelayConnection)
	}
	failoverRoom, err := pakekey.DeriveSubRoom(c.Key, c.Options.RoomName, "control-failover", epoch)
	if err != nil {
		return nil, "", err
	}

	parentCtx := c.clientContext()
	if attempt != nil && attempt.ctx != nil {
		parentCtx = attempt.ctx
	}
	dialTimeout := max(c.orderedCandidateDialTimeout(), 2*time.Second)
	var failures []error
	for _, address := range candidates {
		if ctxErr := parentCtx.Err(); ctxErr != nil {
			return nil, "", ctxErr
		}
		dialCtx, cancelDial := context.WithTimeout(parentCtx, dialTimeout)
		conn, _, _, capability, dialErr := tcp.ConnectToTCPServerControlContext(
			dialCtx,
			address,
			c.Options.RelayPassword,
			failoverRoom,
			dialTimeout,
		)
		cancelDial()
		if dialErr != nil {
			failures = append(failures, fmt.Errorf("%s: %w", address, dialErr))
			continue
		}
		c.setRelayControlRoute(address, capability, false)
		c.setConnection(0, conn)
		attempt.setControl(conn)
		log.Debugf("migrated control channel mid-session to %s (epoch %d)", address, epoch)
		return conn, address, nil
	}
	return nil, "", fmt.Errorf("%w: mid-session control failover failed: %v", ErrRelayConnection, errors.Join(failures...))
}

func (c *Client) sendControlSync(attempt *transferAttemptState) error {
	ctrl := attempt.getControl()
	if ctrl == nil {
		ctrl = c.connection(0)
	}
	if ctrl == nil || len(c.Key) == 0 {
		return nil
	}
	state := c.lifecycleSnapshot()
	syncMsg := ControlSync{
		ActivePaths:       attempt.activeDataPathIDs(),
		FileIndex:         c.FilesToTransferCurrentNum,
		TransferCompleted: state.Successful,
	}
	if c.Options.IsSender {
		syncMsg.FileDone = !state.FileTransferred
	} else {
		c.receiveMutex.Lock()
		syncMsg.FileDone = c.CurrentFileIsClosed
		c.receiveMutex.Unlock()
	}
	payload, err := json.Marshal(syncMsg)
	if err != nil {
		return err
	}
	return message.Send(ctrl, c.Key, message.Message{
		Type:  message.TypeControlSync,
		Bytes: payload,
	})
}

func (c *Client) handleSenderCloseRequest(attempt *transferAttemptState) error {
	c.joinSenderUnit()
	c.finishProgress()
	log.Debug("close-sender received...")
	c.updateLifecycle(func(state *transferLifecycle) {
		state.FileTransferred = false
		state.RecipientRequested = false
	})
	log.Debug("sending close-recipient")
	return message.Send(c.connection(0), c.Key, message.Message{
		Type: message.TypeCloseRecipient,
	})
}

func (c *Client) processControlSync(m message.Message, attempt *transferAttemptState) (bool, error) {
	var syncMsg ControlSync
	if err := json.Unmarshal(m.Bytes, &syncMsg); err != nil {
		return false, fmt.Errorf("decode control sync: %w", err)
	}

	// Reconcile dropped multipath paths if peer isolated a path right across the failover.
	if attempt.hasMultipathPaths() && len(syncMsg.ActivePaths) > 0 {
		for _, id := range attempt.activeDataPathIDs() {
			if !slices.Contains(syncMsg.ActivePaths, id) {
				if p := attempt.dropDataPath(id); p != nil {
					c.closeDataPath(p)
				}
				c.dropSenderQueuePath(id)
			}
		}
	}

	if syncMsg.TransferCompleted && !c.lifecycleSnapshot().Successful {
		c.updateLifecycle(func(state *transferLifecycle) { state.Successful = true })
		c.tailcat.terminal.Store(true)
		if c.Options.IsSender {
			_ = message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeFinished})
		}
		return true, nil
	}

	state := c.lifecycleSnapshot()
	if c.Options.IsSender {
		if syncMsg.FileDone && syncMsg.FileIndex == c.FilesToTransferCurrentNum && state.FileTransferred {
			return false, c.handleSenderCloseRequest(attempt)
		}
		return false, nil
	}

	// Receiver recovery if close-recipient or recipient-ready crossed a control outage.
	c.receiveMutex.Lock()
	recvFileClosed := c.CurrentFileIsClosed
	c.receiveMutex.Unlock()
	if syncMsg.FileDone && recvFileClosed && state.RecipientRequested {
		c.updateLifecycle(func(state *transferLifecycle) {
			state.FileTransferred = false
			state.RecipientRequested = false
		})
	} else if !syncMsg.FileDone && recvFileClosed && state.FileInfoTransferred && !state.Successful {
		_ = message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeCloseSender})
	}
	return false, nil
}
