package croc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/publicrelay"
	"github.com/schollz/croc/v11/src/tcp"
)

const (
	multipathRelayFeature       = "multipath-relay-v1"
	multipathRelayActiveFeature = "multipath-relay-active-v1"

	defaultMultipathRelayCount    = 3
	defaultMultipathConnsPerRelay = 2
	maxMultipathConnsPerRelay     = 4
	defaultMultipathMinBytes      = int64(8 << 20)
	defaultMultipathDialTimeout   = 5 * time.Second
	multipathAckBatchSize         = 32
)

// MultipathPathSpec describes one relay data path proposed by the sender.
type MultipathPathSpec struct {
	PathID      string   `json:"path_id"`
	RelayAddr   string   `json:"relay_addr"`
	Ports       []string `json:"ports,omitempty"`
	Connections int      `json:"connections"`
}

// MultipathOffer lists the parallel relay paths offered for a transfer.
type MultipathOffer struct {
	Paths []MultipathPathSpec `json:"paths"`
}

// MultipathReady lists the offered PathIDs successfully opened by the receiver.
type MultipathReady struct {
	Paths []string `json:"paths"`
}

// MultipathPathDrop identifies a failed or rejected multipath relay path.
type MultipathPathDrop struct {
	PathID string `json:"path_id"`
	Reason string `json:"reason,omitempty"`
}

// MultipathAck confirms received chunk byte offsets in batches over control.
type MultipathAck struct {
	Offsets []int64 `json:"offsets"`
}

type dataPath struct {
	PathID    string
	RelayAddr string
	Ports     []string
	Conns     []*comm.Comm
	Closed    atomic.Bool
}

type multipathRelayCandidate struct {
	address  string
	ports    []string
	operator string
}

func (c *Client) multipathMinBytes() int64 {
	if c.multipathMinBytesOverride > 0 {
		return c.multipathMinBytesOverride
	}
	return defaultMultipathMinBytes
}

func (c *Client) multipathConnsPerRelay() int {
	if c.Options.NoMultiplexing {
		return 1
	}
	if c.multipathConnsPerRelayOverride > 0 {
		return min(c.multipathConnsPerRelayOverride, maxMultipathConnsPerRelay)
	}
	return defaultMultipathConnsPerRelay
}

func (c *Client) multipathDialTimeout() time.Duration {
	if c.multipathDialTimeoutOverride > 0 {
		return c.multipathDialTimeoutOverride
	}
	return max(defaultMultipathDialTimeout, c.orderedCandidateDialTimeout())
}

func (c *Client) multipathAllowedRelays() map[string]struct{} {
	allowed := make(map[string]struct{})
	for _, candidate := range c.controlRelayCandidates() {
		if norm := normalizeRelayAddress(candidate); norm != "" {
			allowed[norm] = struct{}{}
		}
	}
	return allowed
}

func (c *Client) multipathRelayCandidates() []multipathRelayCandidate {
	type nodeMeta struct {
		ports    []string
		operator string
	}
	directoryNodes := c.relayNodes
	if len(directoryNodes) == 0 {
		directoryNodes = publicrelay.DefaultNodes()
	}
	metaByAddr := make(map[string]nodeMeta, len(directoryNodes))
	for _, node := range directoryNodes {
		addr := normalizeRelayAddress(node.Address)
		if addr == "" {
			continue
		}
		if _, exists := metaByAddr[addr]; !exists {
			metaByAddr[addr] = nodeMeta{
				ports:    append([]string(nil), node.Ports...),
				operator: strings.TrimSpace(node.Operator),
			}
		}
	}

	raw := c.controlRelayCandidates()
	ordered := make([]multipathRelayCandidate, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, addr := range raw {
		norm := normalizeRelayAddress(addr)
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		meta := metaByAddr[norm]
		ordered = append(ordered, multipathRelayCandidate{
			address:  norm,
			ports:    meta.ports,
			operator: meta.operator,
		})
	}
	if len(ordered) <= defaultMultipathRelayCount {
		return ordered
	}

	// Prefer distinct operators first, then backfill up to defaultMultipathRelayCount.
	selected := make([]multipathRelayCandidate, 0, defaultMultipathRelayCount)
	picked := make([]bool, len(ordered))
	seenOps := make(map[string]struct{})
	for i, cand := range ordered {
		if len(selected) >= defaultMultipathRelayCount {
			break
		}
		if cand.operator == "" {
			continue
		}
		if _, exists := seenOps[cand.operator]; exists {
			continue
		}
		seenOps[cand.operator] = struct{}{}
		picked[i] = true
		selected = append(selected, cand)
	}
	for i, cand := range ordered {
		if len(selected) >= defaultMultipathRelayCount {
			break
		}
		if !picked[i] {
			selected = append(selected, cand)
		}
	}
	return selected
}

func (c *Client) multipathEligible() bool {
	if !c.Options.IsSender || !c.peerMultipathRelay {
		return false
	}
	if c.Options.OnlyLocal {
		return false
	}
	ctrlAddr, _ := c.currentRelayControlRoute()
	if c.relayControlRouteIsPeerToPeer(ctrlAddr) {
		return false
	}
	if c.bundles.active != nil && c.bundles.active.lifecycle.ActiveID != 0 {
		return false
	}
	if c.tailcat.transferBytes.Load() < c.multipathMinBytes() {
		return false
	}
	return len(c.multipathRelayCandidates()) >= 2
}

func parseMultipathBannerPorts(banner string) []string {
	trimmed := strings.TrimSpace(banner)
	if trimmed == "" || trimmed == "ok" || trimmed == "handshake" {
		return nil
	}
	parts := strings.Split(trimmed, ",")
	ports := make([]string, 0, len(parts))
	for _, part := range parts {
		p := strings.TrimSpace(part)
		if p == "" || p == "ok" || p == "handshake" {
			continue
		}
		ports = append(ports, p)
	}
	return ports
}

func (c *Client) dialMultipathPath(attempt *transferAttemptState, spec MultipathPathSpec, startReceive bool) (*dataPath, error) {
	addr := normalizeRelayAddress(spec.RelayAddr)
	if addr == "" {
		return nil, fmt.Errorf("invalid multipath relay address %q", spec.RelayAddr)
	}
	relayHost, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("bad multipath relay address %s: %w", addr, err)
	}
	subRoom0, err := pakekey.DeriveSubRoom(c.Key, c.Options.RoomName, spec.PathID, 0)
	if err != nil {
		return nil, err
	}

	timeout := c.multipathDialTimeout()
	dialCtx, cancel := context.WithTimeout(c.stop.ctx, timeout)
	defer cancel()

	conn0, banner, _, capability, err := tcp.ConnectToTCPServerControlContext(
		dialCtx,
		addr,
		c.Options.RelayPassword,
		subRoom0,
		timeout,
	)
	if err != nil {
		return nil, fmt.Errorf("dial multipath slot 0 on %s: %w", addr, err)
	}

	opened := []*comm.Comm{conn0}
	bannerPorts := parseMultipathBannerPorts(banner)
	targetConns := spec.Connections
	if targetConns < 1 {
		targetConns = 1
	}
	if targetConns > maxMultipathConnsPerRelay {
		targetConns = maxMultipathConnsPerRelay
	}
	extra := min(targetConns-1, len(bannerPorts))
	for s := 1; s <= extra; s++ {
		port := bannerPorts[s-1]
		dataServer := net.JoinHostPort(relayHost, port)
		subRoom := fmt.Sprintf("%s-%d", subRoom0, s-1)
		var extraConn *comm.Comm
		var fast bool
		if capability != "" {
			extraConn, _, _, fast, err = tcp.ConnectToTCPServerWithCapabilityContext(
				dialCtx,
				dataServer,
				c.Options.RelayPassword,
				subRoom,
				capability,
				timeout,
			)
		} else {
			derivedRoom, derr := pakekey.DeriveSubRoom(c.Key, c.Options.RoomName, spec.PathID, s)
			if derr != nil {
				err = derr
			} else {
				extraConn, _, _, _, err = tcp.ConnectToTCPServerControlContext(
					dialCtx,
					dataServer,
					c.Options.RelayPassword,
					derivedRoom,
					timeout,
				)
			}
		}
		if err != nil {
			log.Debugf("multipath slot %d on %s (%s) failed: %v", s, spec.PathID, dataServer, err)
			break
		}
		if fast {
			log.Debugf("used fast relay admission on multipath path %s port %s", spec.PathID, port)
		}
		opened = append(opened, extraConn)
	}

	path := &dataPath{
		PathID:    spec.PathID,
		RelayAddr: addr,
		Ports:     append([]string(nil), bannerPorts...),
	}

	attempt.dataMu.Lock()
	if attempt.dataClosed {
		attempt.dataMu.Unlock()
		for _, conn := range opened {
			conn.Close()
		}
		return nil, context.Canceled
	}
	indices := make([]int, 0, len(opened))
	for _, conn := range opened {
		idx := c.appendRelayDataConnection(conn)
		if idx < 0 {
			attempt.dataMu.Unlock()
			for _, pConn := range path.Conns {
				c.removeRelayDataConnection(pConn)
			}
			for _, rem := range opened[len(path.Conns):] {
				rem.Close()
			}
			return nil, context.Canceled
		}
		path.Conns = append(path.Conns, conn)
		indices = append(indices, idx)
	}
	attempt.dataMu.Unlock()

	added := attempt.addDataPath(path)
	if !added {
		c.closeDataPath(path)
		return nil, fmt.Errorf("multipath path %s not confirmed ready by peer", spec.PathID)
	}

	if startReceive && !c.Options.IsSender {
		for k, conn := range path.Conns {
			c.startReceiveData(indices[k]-1, conn, attempt)
		}
	} else if c.Options.IsSender {
		for _, conn := range path.Conns {
			c.startLateSenderWorker(conn, attempt)
		}
	}
	return path, nil
}

func (c *Client) openMultipathDataPaths(attempt *transferAttemptState, specs []MultipathPathSpec, startReceive bool) ([]*dataPath, error) {
	type pathDialResult struct {
		index int
		path  *dataPath
		err   error
	}
	results := make([]pathDialResult, len(specs))
	var wg sync.WaitGroup
	wg.Add(len(specs))
	for i, spec := range specs {
		go func(idx int, s MultipathPathSpec) {
			defer wg.Done()
			p, err := c.dialMultipathPath(attempt, s, startReceive)
			results[idx] = pathDialResult{index: idx, path: p, err: err}
		}(i, spec)
	}
	wg.Wait()

	opened := make([]*dataPath, 0, len(specs))
	var firstErr error
	for _, res := range results {
		if res.err != nil {
			log.Debugf("multipath path %s (%s) unavailable: %v", specs[res.index].PathID, specs[res.index].RelayAddr, res.err)
			if firstErr == nil {
				firstErr = res.err
			}
			continue
		}
		opened = append(opened, res.path)
	}
	if len(opened) == 0 {
		if firstErr == nil {
			firstErr = errors.New("no multipath paths opened")
		}
		return nil, fmt.Errorf("%w: could not open any multipath relay channel: %v", ErrRelayConnection, firstErr)
	}
	return opened, nil
}

func (c *Client) activateMultipathRelaySender(attempt *transferAttemptState) error {
	candidates := c.multipathRelayCandidates()
	connsPerRelay := c.multipathConnsPerRelay()
	offer := MultipathOffer{
		Paths: make([]MultipathPathSpec, 0, len(candidates)),
	}
	for i, cand := range candidates {
		offer.Paths = append(offer.Paths, MultipathPathSpec{
			PathID:      fmt.Sprintf("p%d", i),
			RelayAddr:   cand.address,
			Ports:       append([]string(nil), cand.ports...),
			Connections: connsPerRelay,
		})
	}
	payload, err := json.Marshal(offer)
	if err != nil {
		return fmt.Errorf("encode multipath offer: %w", err)
	}
	if err := message.Send(c.connection(0), c.Key, message.Message{
		Type:  message.TypeMultipathOffer,
		Bytes: payload,
	}); err != nil {
		return fmt.Errorf("send multipath offer: %w", err)
	}

	log.Debugf("offered %d multipath relay paths", len(offer.Paths))
	if _, err := c.openMultipathDataPaths(attempt, offer.Paths, false); err != nil {
		return err
	}
	unready, noOverlap := attempt.completeMultipathOpen()
	c.closeDataPaths(unready)
	if noOverlap {
		return fmt.Errorf("%w: peer confirmed no overlapping multipath paths", ErrRelayConnection)
	}
	c.selectedDataTransport.Store(selectedTransportRelay)
	attempt.finishTailcatSetup()
	return c.finishDataTransportActivation()
}

func (c *Client) processMultipathOffer(m message.Message, attempt *transferAttemptState) error {
	if c.Options.IsSender {
		return errors.New("sender rejected a multipath offer from the receiver")
	}
	if !c.peerMultipathRelay {
		return errors.New("multipath offer received without negotiated multipath support")
	}
	if c.multipathOfferReceived {
		return errors.New("duplicate multipath offer rejected")
	}
	c.multipathOfferReceived = true

	var offer MultipathOffer
	if err := json.Unmarshal(m.Bytes, &offer); err != nil {
		return fmt.Errorf("decode multipath offer: %w", err)
	}
	if len(offer.Paths) == 0 {
		return errors.New("multipath offer contained no paths")
	}

	allowed := c.multipathAllowedRelays()
	seenIDs := make(map[string]struct{}, len(offer.Paths))
	validSpecs := make([]MultipathPathSpec, 0, len(offer.Paths))
	for _, spec := range offer.Paths {
		if spec.PathID == "" {
			return errors.New("multipath offer contained empty path_id")
		}
		if _, dup := seenIDs[spec.PathID]; dup {
			return fmt.Errorf("multipath offer contained duplicate path_id %q", spec.PathID)
		}
		seenIDs[spec.PathID] = struct{}{}
		if spec.Connections <= 0 || spec.Connections > maxMultipathConnsPerRelay {
			return fmt.Errorf("multipath offer contained invalid connections count %d for %q", spec.Connections, spec.PathID)
		}
		norm := normalizeRelayAddress(spec.RelayAddr)
		if _, ok := allowed[norm]; !ok {
			log.Debugf("ignoring unauthorized multipath relay %q (%s) outside configured relay pool", spec.RelayAddr, spec.PathID)
			continue
		}
		spec.RelayAddr = norm
		validSpecs = append(validSpecs, spec)
	}
	if len(validSpecs) == 0 {
		return errors.New("multipath offer contained no authorized relay addresses")
	}

	opened, err := c.openMultipathDataPaths(attempt, validSpecs, true)
	if err != nil {
		return err
	}
	readyIDs := make([]string, 0, len(opened))
	for _, p := range opened {
		readyIDs = append(readyIDs, p.PathID)
	}
	readyPayload, err := json.Marshal(MultipathReady{Paths: readyIDs})
	if err != nil {
		return fmt.Errorf("encode multipath ready: %w", err)
	}
	if err := message.Send(c.connection(0), c.Key, message.Message{
		Type:  message.TypeMultipathReady,
		Bytes: readyPayload,
	}); err != nil {
		return fmt.Errorf("send multipath ready: %w", err)
	}

	c.selectedDataTransport.Store(selectedTransportRelay)
	attempt.finishTailcatSetup()
	return c.finishDataTransportActivation()
}

func (c *Client) closeDataPath(p *dataPath) {
	if p == nil {
		return
	}
	p.Closed.Store(true)
	for _, conn := range p.Conns {
		c.removeRelayDataConnection(conn)
	}
}

func (c *Client) closeDataPaths(paths []*dataPath) {
	for _, p := range paths {
		c.closeDataPath(p)
	}
}

func (c *Client) processMultipathReady(m message.Message, attempt *transferAttemptState) error {
	if !c.Options.IsSender {
		return errors.New("receiver rejected a multipath ready message from sender")
	}
	var ready MultipathReady
	if err := json.Unmarshal(m.Bytes, &ready); err != nil {
		return fmt.Errorf("decode multipath ready: %w", err)
	}
	if len(ready.Paths) == 0 {
		return errors.New("multipath ready contained no ready paths")
	}

	// Close any sender-side dataPath that the receiver could not open so chunks are
	// only routed through mutually confirmed paths. Only reject zero overlap once
	// the sender's own parallel dials have finished.
	unready, openComplete, activeCount := attempt.applyMultipathReady(ready.Paths)
	c.closeDataPaths(unready)
	if openComplete && activeCount == 0 {
		return fmt.Errorf("%w: peer confirmed no overlapping multipath paths", ErrRelayConnection)
	}
	return nil
}

func (c *Client) processMultipathPathDrop(m message.Message, attempt *transferAttemptState) error {
	var drop MultipathPathDrop
	if len(m.Bytes) > 0 {
		if err := json.Unmarshal(m.Bytes, &drop); err != nil {
			return fmt.Errorf("decode multipath path drop: %w", err)
		}
	}
	if drop.PathID == "" {
		drop.PathID = m.Message
	}
	if drop.PathID == "" {
		return errors.New("multipath path drop missing path_id")
	}
	if p := attempt.dropDataPath(drop.PathID); p != nil {
		c.closeDataPath(p)
		log.Debugf("closed dropped multipath path %s (%s)", drop.PathID, drop.Reason)
	}
	remaining := c.dropSenderQueuePath(drop.PathID)
	if c.Options.IsSender && attempt.hasMultipathPaths() && remaining == 0 && attempt.activeDataPathCount() == 0 {
		if c.ctxErr() == nil && c.activeTransferStarted() {
			return transferDisconnectError{err: fmt.Errorf("%w: all multipath relay paths dropped", ErrRelayConnection)}
		}
	}
	return nil
}

func (c *Client) dropSenderQueuePath(pathID string) int {
	if pathID == "" {
		return 0
	}
	c.senderDataMu.Lock()
	queue := c.senderChunkQueue
	c.senderDataMu.Unlock()
	if queue == nil {
		return -1
	}
	return queue.DropPath(pathID)
}

// isolateMultipathPath closes all connections belonging to pathID, optionally
// notifies the peer via TypeMultipathPathDrop, and returns the count of active
// multipath paths remaining in attempt.
func (c *Client) isolateMultipathPath(attempt *transferAttemptState, pathID, reason string, notifyPeer bool) int {
	if attempt == nil || pathID == "" {
		return 0
	}
	dropped := attempt.dropDataPath(pathID)
	if dropped != nil {
		c.closeDataPath(dropped)
		log.Debugf("isolated multipath path %s: %s", pathID, reason)
		if notifyPeer && c.connection(0) != nil && c.ctxErr() == nil && !c.lifecycleSnapshot().Successful {
			payload, err := json.Marshal(MultipathPathDrop{PathID: pathID, Reason: reason})
			if err == nil {
				if sendErr := message.Send(c.connection(0), c.Key, message.Message{
					Type:    message.TypeMultipathPathDrop,
					Message: pathID,
					Bytes:   payload,
				}); sendErr != nil {
					log.Debugf("best-effort multipath-path-drop send failed for %s: %v", pathID, sendErr)
				}
			}
		}
	}
	return attempt.activeDataPathCount()
}

func (c *Client) sendMultipathAck(offsets []int64) {
	if len(offsets) == 0 || c.connection(0) == nil || c.Key == nil {
		return
	}
	if c.ctxErr() != nil || c.lifecycleSnapshot().Successful {
		return
	}
	payload, err := json.Marshal(MultipathAck{Offsets: offsets})
	if err != nil {
		return
	}
	if err := message.Send(c.connection(0), c.Key, message.Message{
		Type:  message.TypeMultipathAck,
		Bytes: payload,
	}); err != nil {
		log.Debugf("multipath ack send failed: %v", err)
	}
}

func (c *Client) processMultipathAck(m message.Message) error {
	if !c.Options.IsSender {
		return nil
	}
	var ack MultipathAck
	if err := json.Unmarshal(m.Bytes, &ack); err != nil {
		return fmt.Errorf("decode multipath ack: %w", err)
	}
	c.senderDataMu.Lock()
	queue := c.senderChunkQueue
	c.senderDataMu.Unlock()
	if queue != nil {
		queue.Ack(ack.Offsets...)
	}
	return nil
}

type receiveChunkTracker struct {
	chunkSize int64
	bits      []uint64
	extra     map[int64]struct{}
}

func newReceiveChunkTracker(fileSize, chunkSize int64) *receiveChunkTracker {
	if chunkSize <= 0 {
		return &receiveChunkTracker{chunkSize: 0}
	}
	numChunks := int64(0)
	if fileSize > 0 {
		numChunks = (fileSize + chunkSize - 1) / chunkSize
	}
	words := int((numChunks + 63) / 64)
	if words < 0 {
		words = 0
	}
	return &receiveChunkTracker{
		chunkSize: chunkSize,
		bits:      make([]uint64, words),
	}
}

func (t *receiveChunkTracker) has(position int64) bool {
	if t == nil {
		return false
	}
	if t.chunkSize > 0 && position >= 0 && position%t.chunkSize == 0 {
		idx := position / t.chunkSize
		word := int(idx / 64)
		if word >= 0 && word < len(t.bits) {
			return (t.bits[word] & (uint64(1) << (idx % 64))) != 0
		}
	}
	_, ok := t.extra[position]
	return ok
}

// mark records position if not yet seen and returns true on first receipt.
func (t *receiveChunkTracker) mark(position int64) bool {
	if t == nil {
		return true
	}
	if t.chunkSize > 0 && position >= 0 && position%t.chunkSize == 0 {
		idx := position / t.chunkSize
		word := int(idx / 64)
		if word >= 0 && word < len(t.bits) {
			mask := uint64(1) << (idx % 64)
			if (t.bits[word] & mask) != 0 {
				return false
			}
			t.bits[word] |= mask
			return true
		}
	}
	if t.extra == nil {
		t.extra = make(map[int64]struct{})
	}
	if _, seen := t.extra[position]; seen {
		return false
	}
	t.extra[position] = struct{}{}
	return true
}

func (a *transferAttemptState) addDataPath(p *dataPath) bool {
	if a == nil || p == nil {
		return false
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	if a.multipathReadySet && !slices.Contains(a.multipathReady, p.PathID) {
		return false
	}
	if a.multipathPaths == nil {
		a.multipathPaths = make(map[string]*dataPath)
	}
	if a.multipathConnPaths == nil {
		a.multipathConnPaths = make(map[*comm.Comm]string)
	}
	a.multipathPaths[p.PathID] = p
	for _, conn := range p.Conns {
		if conn != nil {
			a.multipathConnPaths[conn] = p.PathID
		}
	}
	a.multipathActivated.Store(true)
	return true
}

func (a *transferAttemptState) hasMultipathPaths() bool {
	return a != nil && a.multipathActivated.Load()
}

func (a *transferAttemptState) pathIDForConn(conn *comm.Comm) (string, bool) {
	if a == nil || conn == nil {
		return "", false
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	if a.multipathConnPaths == nil {
		return "", false
	}
	id, ok := a.multipathConnPaths[conn]
	return id, ok && id != ""
}

func (a *transferAttemptState) isPathClosed(pathID string) bool {
	if a == nil || pathID == "" {
		return false
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	p, ok := a.multipathPaths[pathID]
	return !ok || p.Closed.Load()
}

func (a *transferAttemptState) activeDataPathCount() int {
	if a == nil {
		return 0
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	count := 0
	for _, p := range a.multipathPaths {
		if !p.Closed.Load() {
			count++
		}
	}
	return count
}

func (a *transferAttemptState) dropDataPath(pathID string) *dataPath {
	if a == nil {
		return nil
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	p, ok := a.multipathPaths[pathID]
	if ok {
		delete(a.multipathPaths, pathID)
	}
	return p
}

func (a *transferAttemptState) pruneUnreadyLocked(readyIDs []string) []*dataPath {
	var dropped []*dataPath
	for id, p := range a.multipathPaths {
		if !slices.Contains(readyIDs, id) {
			dropped = append(dropped, p)
			delete(a.multipathPaths, id)
		}
	}
	return dropped
}

func (a *transferAttemptState) applyMultipathReady(readyIDs []string) (dropped []*dataPath, openComplete bool, activeCount int) {
	if a == nil {
		return nil, false, 0
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	a.multipathReady = append([]string(nil), readyIDs...)
	a.multipathReadySet = true
	dropped = a.pruneUnreadyLocked(a.multipathReady)
	openComplete = a.multipathOpenComplete
	activeCount = len(a.multipathPaths)
	return dropped, openComplete, activeCount
}

func (a *transferAttemptState) completeMultipathOpen() (dropped []*dataPath, noOverlap bool) {
	if a == nil {
		return nil, false
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	a.multipathOpenComplete = true
	if a.multipathReadySet {
		dropped = a.pruneUnreadyLocked(a.multipathReady)
		noOverlap = len(a.multipathPaths) == 0
	}
	return dropped, noOverlap
}

func (a *transferAttemptState) activeDataPathIDs() []string {
	if a == nil {
		return nil
	}
	a.multipathMu.Lock()
	defer a.multipathMu.Unlock()
	ids := make([]string, 0, len(a.multipathPaths))
	for id, p := range a.multipathPaths {
		if !p.Closed.Load() {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}
