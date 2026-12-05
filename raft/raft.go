// Package raft implements the Raft consensus algorithm: leader election, log
// replication with fast conflict backoff, persistence, and log compaction through
// service snapshots.
package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
)

const (
	heartbeatInterval  = 50 * time.Millisecond
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 600 * time.Millisecond
	tickInterval       = 10 * time.Millisecond
)

type Raft struct {
	mu        sync.Mutex
	peers     []rpc.ClientEnd
	persister Persister
	me        int
	dead      atomic.Bool

	// Persistent state.
	currentTerm int
	votedFor    int
	// log[0] is a sentinel for the last entry covered by the snapshot: its Term is the
	// snapshot's last included term and its index is lastIncludedIndex.
	log               []LogEntry
	lastIncludedIndex int

	// Volatile state.
	role        Role
	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int

	electionDeadline time.Time
	lastBroadcast    time.Time

	applyCh         chan ApplyMsg
	applyCond       *sync.Cond
	pendingSnapshot *ApplyMsg
}

// Make creates a Raft peer. peers[me] is this server's own end and is never called.
func Make(peers []rpc.ClientEnd, me int, persister Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:      peers,
		persister:  persister,
		me:         me,
		votedFor:   -1,
		log:        []LogEntry{{Term: 0}},
		role:       Follower,
		nextIndex:  make([]int, len(peers)),
		matchIndex: make([]int, len(peers)),
		applyCh:    applyCh,
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(persister.ReadRaftState())
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
	rf.resetElectionTimer()

	go rf.ticker()
	go rf.applier()
	return rf
}

// Register exposes this peer's RPC handlers on a server.
func (rf *Raft) Register(srv *rpc.Server) {
	srv.Register("Raft.RequestVote", rpc.Typed(rf.RequestVote))
	srv.Register("Raft.AppendEntries", rpc.Typed(rf.AppendEntries))
	srv.Register("Raft.InstallSnapshot", rpc.Typed(rf.InstallSnapshot))
}

func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// Start proposes a command. It returns immediately; the command is committed only if
// it later shows up on applyCh at the returned index.
func (rf *Raft) Start(command any) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != Leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persist(nil)
	index = rf.lastIndex()
	rf.matchIndex[rf.me] = index
	rf.broadcastLocked()
	return index, rf.currentTerm, true
}

func (rf *Raft) Kill() {
	rf.dead.Store(true)
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool { return rf.dead.Load() }

// ---------- log indexing ----------

func (rf *Raft) lastIndex() int { return rf.lastIncludedIndex + len(rf.log) - 1 }
func (rf *Raft) lastTerm() int  { return rf.log[len(rf.log)-1].Term }
func (rf *Raft) term(i int) int { return rf.log[i-rf.lastIncludedIndex].Term }

func (rf *Raft) entriesFrom(i int) []LogEntry {
	src := rf.log[i-rf.lastIncludedIndex:]
	out := make([]LogEntry, len(src))
	copy(out, src)
	return out
}

func (rf *Raft) firstIndexOfTerm(t, upTo int) int {
	i := upTo
	for i > rf.lastIncludedIndex+1 && rf.term(i-1) == t {
		i--
	}
	return i
}

func (rf *Raft) lastIndexOfTerm(t int) int {
	for i := rf.lastIndex(); i > rf.lastIncludedIndex; i-- {
		if rf.term(i) == t {
			return i
		}
		if rf.term(i) < t {
			break
		}
	}
	return -1
}

// ---------- persistence ----------

func (rf *Raft) encodeState() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(rf.currentTerm); err != nil {
		panic(err)
	}
	_ = enc.Encode(rf.votedFor)
	_ = enc.Encode(rf.lastIncludedIndex)
	_ = enc.Encode(rf.log)
	return buf.Bytes()
}

// persist saves Raft state, and the snapshot too when one is given.
func (rf *Raft) persist(snapshot []byte) {
	rf.persister.Save(rf.encodeState(), snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	var term, voted, lii int
	var log []LogEntry
	if dec.Decode(&term) != nil || dec.Decode(&voted) != nil ||
		dec.Decode(&lii) != nil || dec.Decode(&log) != nil {
		panic("raft: corrupt persisted state")
	}
	rf.currentTerm, rf.votedFor, rf.lastIncludedIndex, rf.log = term, voted, lii, log
}

// ---------- timers ----------

func (rf *Raft) resetElectionTimer() {
	span := electionTimeoutMax - electionTimeoutMin
	rf.electionDeadline = time.Now().Add(electionTimeoutMin + time.Duration(rand.Int63n(int64(span))))
}

func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		now := time.Now()
		switch {
		case rf.role == Leader && now.Sub(rf.lastBroadcast) >= heartbeatInterval:
			rf.broadcastLocked()
		case rf.role != Leader && now.After(rf.electionDeadline):
			rf.startElectionLocked()
		}
		rf.mu.Unlock()
		time.Sleep(tickInterval)
	}
}

func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
	}
	rf.role = Follower
}

// ---------- apply loop ----------

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		for !rf.killed() && rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}
		if snap := rf.pendingSnapshot; snap != nil {
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			rf.applyCh <- *snap
			continue
		}

		start := rf.lastApplied + 1
		end := rf.commitIndex
		msgs := make([]ApplyMsg, 0, end-start+1)
		for i := start; i <= end; i++ {
			e := rf.log[i-rf.lastIncludedIndex]
			msgs = append(msgs, ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: i, CommandTerm: e.Term})
		}
		rf.mu.Unlock()

		for _, m := range msgs {
			rf.applyCh <- m
		}

		rf.mu.Lock()
		if end > rf.lastApplied {
			rf.lastApplied = end
		}
		rf.mu.Unlock()
	}
}
