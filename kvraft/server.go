// Package kvraft is a linearizable key/value service replicated with Raft. Every
// request, reads included, goes through the log; duplicate writes from retrying
// clients are filtered with a per-client sequence table that is part of the snapshot.
package kvraft

import (
	"bytes"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/raft"
)

type result struct {
	term  int
	err   Err
	value string
}

type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    atomic.Bool

	persister    raft.Persister
	maxRaftState int // snapshot when Raft state grows past this many bytes; -1 disables

	data        map[string]string
	lastSeq     map[int64]int64 // highest applied Seq per client
	lastApplied int
	waiters     map[int]chan result
}

func StartKVServer(peers []rpc.ClientEnd, me int, persister raft.Persister, maxRaftState int) *KVServer {
	kv := &KVServer{
		me:           me,
		applyCh:      make(chan raft.ApplyMsg),
		persister:    persister,
		maxRaftState: maxRaftState,
		data:         make(map[string]string),
		lastSeq:      make(map[int64]int64),
		waiters:      make(map[int]chan result),
	}
	kv.restore(persister.ReadSnapshot())
	kv.rf = raft.Make(peers, me, persister, kv.applyCh)
	go kv.applyLoop()
	return kv
}

func (kv *KVServer) Register(srv *rpc.Server) {
	kv.rf.Register(srv)
	srv.Register("KV.Get", rpc.Typed(kv.Get))
	srv.Register("KV.PutAppend", rpc.Typed(kv.PutAppend))
}

func (kv *KVServer) Raft() *raft.Raft { return kv.rf }

func (kv *KVServer) Kill() {
	kv.dead.Store(true)
	kv.rf.Kill()
}

func (kv *KVServer) killed() bool { return kv.dead.Load() }

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	r := kv.submit(Op{Kind: OpGet, Key: args.Key, ClientID: args.ClientID, Seq: args.Seq})
	reply.Err, reply.Value = r.err, r.value
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	r := kv.submit(Op{Kind: args.Kind, Key: args.Key, Value: args.Value, ClientID: args.ClientID, Seq: args.Seq})
	reply.Err = r.err
}

// submit appends op to the log and waits for it to be applied at the index Raft
// returned. If a different entry lands there (leadership changed), the client must
// retry elsewhere.
func (kv *KVServer) submit(op Op) result {
	index, term, isLeader := kv.rf.Start(op)
	if !isLeader {
		return result{err: ErrWrongLeader}
	}
	kv.mu.Lock()
	ch := make(chan result, 1)
	kv.waiters[index] = ch
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		delete(kv.waiters, index)
		kv.mu.Unlock()
	}()

	select {
	case r := <-ch:
		if r.term != term {
			return result{err: ErrWrongLeader}
		}
		return r
	case <-time.After(applyTimeout):
		return result{err: ErrTimeout}
	}
}

func (kv *KVServer) applyLoop() {
	for msg := range kv.applyCh {
		if kv.killed() {
			return
		}
		kv.mu.Lock()
		switch {
		case msg.SnapshotValid:
			if msg.SnapshotIndex > kv.lastApplied {
				kv.restore(msg.Snapshot)
				kv.lastApplied = msg.SnapshotIndex
			}
		case msg.CommandValid:
			if msg.CommandIndex <= kv.lastApplied {
				break
			}
			kv.lastApplied = msg.CommandIndex
			op := msg.Command.(Op)
			r := kv.apply(op)
			r.term = msg.CommandTerm
			if ch, ok := kv.waiters[msg.CommandIndex]; ok {
				ch <- r
			}
			if kv.maxRaftState > 0 && kv.persister.RaftStateSize() >= kv.maxRaftState {
				kv.rf.Snapshot(msg.CommandIndex, kv.encode())
			}
		}
		kv.mu.Unlock()
	}
}

func (kv *KVServer) apply(op Op) result {
	if op.Kind == OpGet {
		v, ok := kv.data[op.Key]
		if !ok {
			return result{err: ErrNoKey}
		}
		return result{err: OK, value: v}
	}
	if op.Seq <= kv.lastSeq[op.ClientID] {
		return result{err: OK}
	}
	kv.lastSeq[op.ClientID] = op.Seq
	switch op.Kind {
	case OpPut:
		kv.data[op.Key] = op.Value
	case OpAppend:
		kv.data[op.Key] += op.Value
	}
	return result{err: OK}
}

func (kv *KVServer) encode() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	_ = enc.Encode(kv.data)
	_ = enc.Encode(kv.lastSeq)
	return buf.Bytes()
}

func (kv *KVServer) restore(snapshot []byte) {
	if len(snapshot) == 0 {
		return
	}
	dec := gob.NewDecoder(bytes.NewBuffer(snapshot))
	var data map[string]string
	var lastSeq map[int64]int64
	if dec.Decode(&data) != nil || dec.Decode(&lastSeq) != nil {
		panic("kvraft: corrupt snapshot")
	}
	kv.data, kv.lastSeq = data, lastSeq
}
