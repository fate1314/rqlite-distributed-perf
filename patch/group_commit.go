package store

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rqlite/rqlite/v8/command/proto"
)

type groupCommitReq struct {
	ex     *proto.ExecuteRequest
	respCh chan groupCommitResp
}

type groupCommitResp struct {
	results []*proto.ExecuteQueryResponse
	err     error
}

// SyncGroupCommitter coalesces concurrent synchronous Execute requests into a
// single Raft log entry and SQLite transaction using an adaptive coalescing
// window, preserving full Raft linearizable durability and per-request error
// isolation.
type SyncGroupCommitter struct {
	enabled   bool
	maxBatch  int
	minWindow time.Duration
	maxWindow time.Duration
	execFn    func(*proto.ExecuteRequest) ([]*proto.ExecuteQueryResponse, error)

	mu            sync.Mutex
	pending       []*groupCommitReq
	inFlight      bool
	timer         *time.Timer
	lastBatchSize int

	totalBatches  atomic.Uint64
	totalRequests atomic.Uint64
	totalFallback atomic.Uint64
}

func newSyncGroupCommitter(execFn func(*proto.ExecuteRequest) ([]*proto.ExecuteQueryResponse, error)) *SyncGroupCommitter {
	enabled := os.Getenv("RQLITE_GROUP_COMMIT") == "1"
	maxBatch := 64
	if v, err := strconv.Atoi(os.Getenv("RQLITE_GROUP_COMMIT_MAX_BATCH")); err == nil && v > 0 {
		maxBatch = v
	}
	maxWindowUs := 3000 // 3ms adaptive upper bound under concurrency
	if v, err := strconv.Atoi(os.Getenv("RQLITE_GROUP_COMMIT_WINDOW_US")); err == nil && v >= 0 {
		maxWindowUs = v
	}
	minWindowUs := 200 // 0.2ms low-latency window for sequential c=1 traffic
	if maxWindowUs < minWindowUs {
		minWindowUs = maxWindowUs
	}
	return &SyncGroupCommitter{
		enabled:       enabled,
		maxBatch:      maxBatch,
		minWindow:     time.Duration(minWindowUs) * time.Microsecond,
		maxWindow:     time.Duration(maxWindowUs) * time.Microsecond,
		execFn:        execFn,
		lastBatchSize: 1,
	}
}

func (gc *SyncGroupCommitter) Enabled() bool {
	return gc != nil && gc.enabled
}

func (gc *SyncGroupCommitter) adaptiveWindowLocked() time.Duration {
	if gc.lastBatchSize <= 1 && len(gc.pending) <= 1 {
		return gc.minWindow
	}
	return gc.maxWindow
}

// Submit enqueues an ExecuteRequest and blocks until Raft quorum commit & FSM apply complete.
func (gc *SyncGroupCommitter) Submit(ex *proto.ExecuteRequest) ([]*proto.ExecuteQueryResponse, error) {
	if ex == nil || ex.Request == nil || len(ex.Request.Statements) == 0 || ex.Request.Transaction || ex.Timings {
		return gc.execFn(ex)
	}

	req := &groupCommitReq{
		ex:     ex,
		respCh: make(chan groupCommitResp, 1),
	}

	gc.mu.Lock()
	gc.pending = append(gc.pending, req)
	if !gc.inFlight {
		if len(gc.pending) >= gc.maxBatch || gc.maxWindow == 0 {
			if gc.timer != nil {
				gc.timer.Stop()
				gc.timer = nil
			}
			gc.inFlight = true
			batch := gc.takeBatchLocked()
			gc.mu.Unlock()
			go gc.flushBatch(batch)
		} else if gc.timer == nil {
			w := gc.adaptiveWindowLocked()
			gc.timer = time.AfterFunc(w, gc.onTimer)
			gc.mu.Unlock()
		} else {
			gc.mu.Unlock()
		}
	} else {
		gc.mu.Unlock()
	}

	resp := <-req.respCh
	return resp.results, resp.err
}

func (gc *SyncGroupCommitter) onTimer() {
	gc.mu.Lock()
	gc.timer = nil
	if gc.inFlight || len(gc.pending) == 0 {
		gc.mu.Unlock()
		return
	}
	gc.inFlight = true
	batch := gc.takeBatchLocked()
	gc.mu.Unlock()
	gc.flushBatch(batch)
}

func (gc *SyncGroupCommitter) takeBatchLocked() []*groupCommitReq {
	n := len(gc.pending)
	if n > gc.maxBatch {
		n = gc.maxBatch
	}
	batch := make([]*groupCommitReq, n)
	copy(batch, gc.pending[:n])
	remaining := copy(gc.pending, gc.pending[n:])
	gc.pending = gc.pending[:remaining]
	gc.lastBatchSize = n
	return batch
}

func (gc *SyncGroupCommitter) flushBatch(batch []*groupCommitReq) {
	for len(batch) > 0 {
		gc.commitBatch(batch)

		gc.mu.Lock()
		if len(gc.pending) >= gc.maxBatch {
			// Full batch already waiting: dispatch immediately with zero wait!
			batch = gc.takeBatchLocked()
			gc.mu.Unlock()
			continue
		}
		gc.inFlight = false
		if len(gc.pending) > 0 && gc.timer == nil {
			// Partial batch waiting: allow adaptive window for sibling clients to arrive.
			w := gc.adaptiveWindowLocked()
			gc.timer = time.AfterFunc(w, gc.onTimer)
		}
		gc.mu.Unlock()
		return
	}
}

func (gc *SyncGroupCommitter) commitBatch(batch []*groupCommitReq) {
	gc.totalBatches.Add(1)
	gc.totalRequests.Add(uint64(len(batch)))

	if len(batch) == 1 {
		res, err := gc.execFn(batch[0].ex)
		batch[0].respCh <- groupCommitResp{results: res, err: err}
		return
	}

	totalStmts := 0
	for _, r := range batch {
		totalStmts += len(r.ex.Request.Statements)
	}
	mergedStmts := make([]*proto.Statement, 0, totalStmts)
	for _, r := range batch {
		mergedStmts = append(mergedStmts, r.ex.Request.Statements...)
	}

	mergedReq := &proto.ExecuteRequest{
		Request: &proto.Request{
			Transaction: true,
			Statements:  mergedStmts,
		},
		Timings: false,
	}

	results, err := gc.execFn(mergedReq)
	needFallback := err != nil || len(results) != totalStmts
	if !needFallback {
		for _, r := range results {
			if r.GetError() != "" {
				needFallback = true
				break
			}
		}
	}

	if needFallback {
		gc.totalFallback.Add(1)
		for _, r := range batch {
			res, e := gc.execFn(r.ex)
			r.respCh <- groupCommitResp{results: res, err: e}
		}
		return
	}

	offset := 0
	for _, r := range batch {
		cnt := len(r.ex.Request.Statements)
		r.respCh <- groupCommitResp{
			results: results[offset : offset+cnt],
			err:     nil,
		}
		offset += cnt
	}
}

// ReadIndexBatcher coalesces concurrent Raft ReadIndex (CommitIndex + VerifyLeader)
// rounds into a single quorum heartbeat while strictly preserving linearizability.
type readIndexWaiter struct {
	ch chan readIndexResp
}

type readIndexResp struct {
	readIndex uint64
	term      uint64
	err       error
}

type ReadIndexBatcher struct {
	enabled     bool
	commitIdxFn func() uint64
	termFn      func() uint64
	verifyFn    func() error

	mu       sync.Mutex
	pending  []*readIndexWaiter
	inFlight bool
}

func newReadIndexBatcher(commitIdxFn, termFn func() uint64, verifyFn func() error) *ReadIndexBatcher {
	return &ReadIndexBatcher{
		enabled:     os.Getenv("RQLITE_READINDEX_OPT") == "1",
		commitIdxFn: commitIdxFn,
		termFn:      termFn,
		verifyFn:    verifyFn,
	}
}

func (rb *ReadIndexBatcher) Enabled() bool {
	return rb != nil && rb.enabled
}

func (rb *ReadIndexBatcher) Wait() (uint64, uint64, error) {
	w := &readIndexWaiter{ch: make(chan readIndexResp, 1)}

	rb.mu.Lock()
	rb.pending = append(rb.pending, w)
	if !rb.inFlight {
		rb.inFlight = true
		batch := rb.pending
		rb.pending = nil
		rb.mu.Unlock()
		go rb.runLoop(batch)
	} else {
		rb.mu.Unlock()
	}

	resp := <-w.ch
	return resp.readIndex, resp.term, resp.err
}

func (rb *ReadIndexBatcher) runLoop(batch []*readIndexWaiter) {
	for len(batch) > 0 {
		termBefore := rb.termFn()
		readIdx := rb.commitIdxFn()
		err := rb.verifyFn()
		termAfter := rb.termFn()
		if err == nil && termBefore != termAfter {
			err = ErrStaleRead
		}
		resp := readIndexResp{
			readIndex: readIdx,
			term:      termAfter,
			err:       err,
		}
		for _, w := range batch {
			w.ch <- resp
		}

		rb.mu.Lock()
		if len(rb.pending) == 0 {
			rb.inFlight = false
			rb.mu.Unlock()
			return
		}
		batch = rb.pending
		rb.pending = nil
		rb.mu.Unlock()
	}
}
