package croc

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/utils"
)

const (
	defaultMultipathInitialHedgeDelay = 250 * time.Millisecond
	minMultipathHedgeDelay            = 100 * time.Millisecond
	maxMultipathHedgeDelay            = 5 * time.Second
	maxChunkRTTSamples                = 64
)

// requestedChunkQueue assigns every requested file offset to workers and tracks
// per-path in-flight offsets for multipath self-healing and tail hedged retries.
// Offsets are generated lazily from chunk ranges so un-claimed backlog does not
// scale with file size.
type requestedChunkQueue struct {
	workers    sync.WaitGroup
	compressed bool
	progress   func(int64, int)
	requireAck bool
	allowHedge bool
	hedgeDelay time.Duration
	nowFn      func() time.Time

	mu              sync.Mutex
	cond            *sync.Cond
	ranges          []int64
	next            int   // index of the current range start in ranges
	step            int64 // chunks already claimed from the current range
	total           int
	completed       int
	closed          bool
	requeue         []int64
	requeueSet      map[int64]struct{}
	inFlight        map[string]map[int64]time.Time
	hedgedAt        map[int64]time.Time
	activePaths     map[string]int
	droppedPaths    map[string]struct{}
	rttSamples      []time.Duration
	hedgeTimerArmed bool
	hedgeTimer      *time.Timer
	stopCancel      func() bool
	done            sync.Once
	onDone          func()
}

func newRequestedChunkQueue(ranges []int64, fileSize, chunkSize int64, onDone func()) *requestedChunkQueue {
	if len(ranges) == 0 {
		ranges = []int64{chunkSize, 0, int64(utils.ChunkRangesCount(nil, fileSize, chunkSize))}
	}
	queue := &requestedChunkQueue{
		ranges:       ranges,
		next:         1,
		onDone:       onDone,
		nowFn:        time.Now,
		requeueSet:   make(map[int64]struct{}),
		inFlight:     make(map[string]map[int64]time.Time),
		hedgedAt:     make(map[int64]time.Time),
		activePaths:  make(map[string]int),
		droppedPaths: make(map[string]struct{}),
	}
	queue.cond = sync.NewCond(&queue.mu)
	// claim hands out exactly total offsets, otherwise onDone would never run
	for i := 2; i < len(ranges); i += 2 {
		if ranges[i] > 0 {
			queue.total += int(ranges[i])
		}
	}
	if queue.total == 0 {
		queue.signalDone()
	}
	return queue
}

func (q *requestedChunkQueue) now() time.Time {
	if q.nowFn != nil {
		return q.nowFn()
	}
	return time.Now()
}

func (q *requestedChunkQueue) nextFromRangesLocked() (int64, bool) {
	for ; q.next+1 < len(q.ranges); q.next += 2 {
		if q.step < q.ranges[q.next+1] {
			offset := q.ranges[q.next] + q.step*q.ranges[0]
			q.step++
			return offset, true
		}
		q.step = 0
	}
	return 0, false
}

func (q *requestedChunkQueue) recordInFlightLocked(pathID string, offset int64, now time.Time) {
	if pathID == "" || !q.requireAck {
		return
	}
	pathMap := q.inFlight[pathID]
	if pathMap == nil {
		pathMap = make(map[int64]time.Time)
		q.inFlight[pathID] = pathMap
	}
	pathMap[offset] = now
}

func (q *requestedChunkQueue) totalInFlightLocked() int {
	total := 0
	for _, pathMap := range q.inFlight {
		total += len(pathMap)
	}
	return total
}

func (q *requestedChunkQueue) inFlightElsewhereLocked(offset int64, excludePath string) bool {
	for pid, pathMap := range q.inFlight {
		if pid == excludePath {
			continue
		}
		if _, ok := pathMap[offset]; ok {
			return true
		}
	}
	return false
}

func (q *requestedChunkQueue) hedgeThresholdLocked() time.Duration {
	if q.hedgeDelay > 0 {
		return q.hedgeDelay
	}
	if len(q.rttSamples) < 3 {
		return defaultMultipathInitialHedgeDelay
	}
	sorted := make([]time.Duration, len(q.rttSamples))
	copy(sorted, q.rttSamples)
	slices.Sort(sorted)
	median := sorted[len(sorted)/2]
	threshold := 2 * median
	if threshold < minMultipathHedgeDelay {
		return minMultipathHedgeDelay
	}
	if threshold > maxMultipathHedgeDelay {
		return maxMultipathHedgeDelay
	}
	return threshold
}

// findHedgeCandidateLocked looks for an in-flight chunk on another path that has
// waited past 2*medianRTT when ranges and requeue are empty. If none is stale yet,
// nextWait returns the earliest remaining wait duration.
func (q *requestedChunkQueue) findHedgeCandidateLocked(pathID string, now time.Time) (offset int64, found bool, nextWait time.Duration) {
	if !q.allowHedge || !q.requireAck || pathID == "" {
		return 0, false, 0
	}
	threshold := q.hedgeThresholdLocked()
	var bestOffset int64
	var bestSent time.Time
	hasCandidate := false

	for pid, pathMap := range q.inFlight {
		if pid == pathID {
			continue
		}
		for off, sentAt := range pathMap {
			if q.inFlight[pathID] != nil {
				if _, alreadyOnPath := q.inFlight[pathID][off]; alreadyOnPath {
					continue
				}
			}
			refTime := sentAt
			if lastHedge, hedged := q.hedgedAt[off]; hedged && lastHedge.After(refTime) {
				refTime = lastHedge
			}
			age := now.Sub(refTime)
			if age >= threshold {
				if !hasCandidate || refTime.Before(bestSent) || (refTime.Equal(bestSent) && off < bestOffset) {
					bestOffset = off
					bestSent = refTime
					hasCandidate = true
				}
			} else {
				rem := threshold - age
				if nextWait == 0 || rem < nextWait {
					nextWait = rem
				}
			}
		}
	}
	return bestOffset, hasCandidate, nextWait
}

func (q *requestedChunkQueue) armHedgeTimerLocked(delay time.Duration) {
	if q.hedgeTimerArmed || delay <= 0 || q.closed {
		return
	}
	q.hedgeTimerArmed = true
	q.hedgeTimer = time.AfterFunc(delay, func() {
		q.mu.Lock()
		q.hedgeTimerArmed = false
		q.cond.Broadcast()
		q.mu.Unlock()
	})
}

func (q *requestedChunkQueue) claim() (int64, bool) {
	return q.ClaimForPath("")
}

// RegisterPath increments the live worker count for pathID synchronously before
// worker goroutines start so early DropPath calls see all active paths.
func (q *requestedChunkQueue) RegisterPath(pathID string) {
	if pathID == "" {
		return
	}
	q.mu.Lock()
	if !q.closed {
		if _, dropped := q.droppedPaths[pathID]; !dropped {
			q.activePaths[pathID]++
		}
	}
	q.mu.Unlock()
}

// UnregisterPath decrements the worker count for pathID when a worker exits.
func (q *requestedChunkQueue) UnregisterPath(pathID string) {
	if pathID == "" {
		return
	}
	q.mu.Lock()
	if cnt := q.activePaths[pathID]; cnt > 1 {
		q.activePaths[pathID] = cnt - 1
	} else {
		delete(q.activePaths, pathID)
	}
	q.cond.Broadcast()
	q.mu.Unlock()
}

// ClaimForPath claims the next offset for pathID, prioritizing reclaimed offsets
// from dropped paths, then un-claimed ranges, and finally tail hedged retries.
func (q *requestedChunkQueue) ClaimForPath(pathID string) (int64, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for {
		if q.closed {
			return 0, false
		}
		if pathID != "" {
			if _, dropped := q.droppedPaths[pathID]; dropped {
				return 0, false
			}
		}

		now := q.now()
		if len(q.requeue) > 0 {
			offset := q.requeue[0]
			q.requeue = q.requeue[1:]
			delete(q.requeueSet, offset)
			q.recordInFlightLocked(pathID, offset, now)
			return offset, true
		}

		if offset, ok := q.nextFromRangesLocked(); ok {
			q.recordInFlightLocked(pathID, offset, now)
			return offset, true
		}

		if offset, ok, waitFor := q.findHedgeCandidateLocked(pathID, now); ok {
			q.hedgedAt[offset] = now
			q.recordInFlightLocked(pathID, offset, now)
			return offset, true
		} else if !q.requireAck || q.totalInFlightLocked() == 0 {
			return 0, false
		} else if waitFor > 0 {
			q.armHedgeTimerLocked(waitFor)
		}

		q.cond.Wait()
	}
}

func (q *requestedChunkQueue) CompleteSend(pathID string, offset int64) {
	if !q.requireAck || pathID == "" {
		q.complete()
	}
}

func (q *requestedChunkQueue) complete() {
	q.mu.Lock()
	q.completed++
	finished := q.completed == q.total
	q.mu.Unlock()
	if finished {
		q.Close()
	}
}

// Ack retires confirmed chunk offsets across all in-flight paths, records RTT
// samples for tail hedging, and signals completion once all chunks are confirmed.
func (q *requestedChunkQueue) Ack(offsets ...int64) {
	if len(offsets) == 0 {
		return
	}
	q.mu.Lock()
	now := q.now()
	newlyCompleted := false
	for _, offset := range offsets {
		removed := false
		for _, pathMap := range q.inFlight {
			if sentAt, ok := pathMap[offset]; ok {
				rtt := now.Sub(sentAt)
				if rtt >= 0 {
					if len(q.rttSamples) >= maxChunkRTTSamples {
						copy(q.rttSamples, q.rttSamples[1:])
						q.rttSamples[len(q.rttSamples)-1] = rtt
					} else {
						q.rttSamples = append(q.rttSamples, rtt)
					}
				}
				delete(pathMap, offset)
				removed = true
			}
		}
		if _, inRequeue := q.requeueSet[offset]; inRequeue {
			delete(q.requeueSet, offset)
			if idx := slices.Index(q.requeue, offset); idx >= 0 {
				q.requeue = append(q.requeue[:idx], q.requeue[idx+1:]...)
			}
			removed = true
		}
		delete(q.hedgedAt, offset)
		if removed {
			q.completed++
			newlyCompleted = true
		}
	}
	finished := q.completed >= q.total
	if newlyCompleted {
		q.cond.Broadcast()
	}
	q.mu.Unlock()
	if finished {
		q.Close()
	}
}

// DropPath isolates a failed path, moves its unconfirmed in-flight offsets that
// are not currently in flight on another live path back into the priority
// requeue, wakes idle workers, and returns the count of remaining active paths.
func (q *requestedChunkQueue) DropPath(pathID string) int {
	if pathID == "" {
		return 0
	}
	q.mu.Lock()
	q.droppedPaths[pathID] = struct{}{}
	delete(q.activePaths, pathID)

	pathMap := q.inFlight[pathID]
	delete(q.inFlight, pathID)
	if len(pathMap) > 0 {
		reclaimed := make([]int64, 0, len(pathMap))
		for offset := range pathMap {
			if q.inFlightElsewhereLocked(offset, pathID) {
				continue
			}
			if _, queued := q.requeueSet[offset]; !queued {
				reclaimed = append(reclaimed, offset)
			}
		}
		slices.Sort(reclaimed)
		for _, offset := range reclaimed {
			q.requeueSet[offset] = struct{}{}
			q.requeue = append(q.requeue, offset)
		}
	}
	remaining := len(q.activePaths)
	q.cond.Broadcast()
	q.mu.Unlock()
	return remaining
}

func (q *requestedChunkQueue) Close() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		if q.hedgeTimer != nil {
			q.hedgeTimer.Stop()
			q.hedgeTimerArmed = false
		}
		q.cond.Broadcast()
	}
	stopCancel := q.stopCancel
	q.stopCancel = nil
	q.mu.Unlock()
	if stopCancel != nil {
		stopCancel()
	}
	q.signalDone()
}

func (q *requestedChunkQueue) signalDone() {
	q.done.Do(func() {
		if q.onDone != nil {
			q.onDone()
		}
	})
}

func (c *Client) startSenderChunkQueue(attempt *transferAttemptState, file *os.File) {
	c.startSenderUnit(attempt, file, c.FilesToTransfer[c.FilesToTransferCurrentNum].Size,
		c.currentFileUsesCompression(), c.CurrentFileChunkRanges, nil)
}

func (c *Client) startSenderUnit(attempt *transferAttemptState, file *os.File, size int64, compressed bool, ranges []int64, progress func(int64, int)) {
	queue := newRequestedChunkQueue(
		ranges,
		size,
		models.TCP_BUFFER_SIZE/2,
		func() {
			log.Debug("closing file")
			if err := file.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				log.Errorf("error closing file: %v", err)
			}
		},
	)
	queue.compressed = compressed
	queue.progress = progress
	if attempt != nil && attempt.hasMultipathPaths() {
		queue.requireAck = true
		queue.allowHedge = len(c.FilesToTransfer) <= 1 || c.FilesToTransferCurrentNum == len(c.FilesToTransfer)-1
		queue.hedgeDelay = c.multipathHedgeDelayOverride
	}
	if attempt != nil && attempt.ctx != nil {
		queue.stopCancel = context.AfterFunc(attempt.ctx, queue.Close)
	}
	c.senderDataMu.Lock()
	c.senderChunkQueue = queue
	c.senderDataAttempt = attempt
	c.senderDataFile = file
	c.senderDataWorkers = make(map[*comm.Comm]struct{})
	c.senderWorkerSequence = 0
	c.senderDataMu.Unlock()

	connections := c.connectionsSnapshot()
	if len(connections) > 0 {
		connections = connections[1:]
	}
	for i, connection := range connections {
		if connection != nil {
			log.Debugf("starting sending over comm %d", i)
			c.startLateSenderWorker(connection, attempt)
		}
	}
}

func (c *Client) startLateSenderWorker(dataConn *comm.Comm, expectedAttempt *transferAttemptState) {
	if dataConn == nil {
		return
	}
	c.senderDataMu.Lock()
	queue, file, attempt := c.senderChunkQueue, c.senderDataFile, c.senderDataAttempt
	if queue == nil || file == nil || attempt == nil || attempt != expectedAttempt {
		c.senderDataMu.Unlock()
		return
	}
	if _, exists := c.senderDataWorkers[dataConn]; exists {
		c.senderDataMu.Unlock()
		return
	}
	c.senderDataWorkers[dataConn] = struct{}{}
	workerID := c.senderWorkerSequence
	c.senderWorkerSequence++
	pathID, _ := attempt.pathIDForConn(dataConn)
	if pathID != "" {
		queue.RegisterPath(pathID)
	}
	queue.workers.Add(1)
	c.senderDataMu.Unlock()
	go func() {
		defer queue.workers.Done()
		if pathID != "" {
			defer queue.UnregisterPath(pathID)
		}
		c.sendData(workerID, dataConn, file, queue, attempt)
	}()
}

// Detach under the same lock used to admit late workers, then join every
// admitted worker before a new payload may use these untagged data frames.
func (c *Client) joinSenderUnit() {
	c.senderDataMu.Lock()
	queue := c.senderChunkQueue
	c.senderChunkQueue, c.senderDataFile, c.senderDataAttempt = nil, nil, nil
	c.senderDataMu.Unlock()
	if queue != nil {
		queue.Close()
		queue.workers.Wait()
	}
}
