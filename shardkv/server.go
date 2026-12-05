// Package shardkv is a sharded key/value store. Each replica group runs Raft, serves
// the shards the controller assigns to it, and moves shards between groups when the
// configuration changes. Every state change, including migration steps, goes through
// the group's log, so replicas agree on which shards they own at each config number.
package shardkv

import (
	"bytes"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/raft"
	"github.com/shiqi1125/raft-kv/shardctrler"
)

const (
	pollInterval = 100 * time.Millisecond
	waitTimeout  = 800 * time.Millisecond
)

type applied struct {
	term  int
	err   Err
	value string
}

type ShardKV struct {
	mu       sync.Mutex
	me       int
	gid      int
	rf       *raft.Raft
	applyCh  chan raft.ApplyMsg
	dead     atomic.Bool
	makeEnd  func(server string) rpc.ClientEnd
	ctrler   *shardctrler.Clerk
	persist  raft.Persister
	maxState int

	shards      map[int]*Shard
	lastSeq     map[int64]int64
	current     shardctrler.Config
	previous    shardctrler.Config
	lastApplied int
	waiters     map[int]chan applied
}

func StartServer(peers []rpc.ClientEnd, me int, persister raft.Persister, maxRaftState int,
	gid int, ctrlers []rpc.ClientEnd, makeEnd func(string) rpc.ClientEnd) *ShardKV {

	kv := &ShardKV{
		me:       me,
		gid:      gid,
		applyCh:  make(chan raft.ApplyMsg),
		makeEnd:  makeEnd,
		ctrler:   shardctrler.MakeClerk(ctrlers),
		persist:  persister,
		maxState: maxRaftState,
		shards:   make(map[int]*Shard),
		lastSeq:  make(map[int64]int64),
		current:  shardctrler.Config{Groups: map[int][]string{}},
		previous: shardctrler.Config{Groups: map[int][]string{}},
		waiters:  make(map[int]chan applied),
	}
	for s := 0; s < shardctrler.NShards; s++ {
		kv.shards[s] = &Shard{State: Serving, Data: map[string]string{}}
	}
	kv.restore(persister.ReadSnapshot())
	kv.rf = raft.Make(peers, me, persister, kv.applyCh)

	go kv.applyLoop()
	go kv.leaderLoop("config", kv.pollConfig)
	go kv.leaderLoop("pull", kv.pullShards)
	go kv.leaderLoop("gc", kv.gcShards)
	return kv
}

func (kv *ShardKV) Register(srv *rpc.Server) {
	kv.rf.Register(srv)
	srv.Register("ShardKV.Do", rpc.Typed(kv.Do))
	srv.Register("ShardKV.Pull", rpc.Typed(kv.Pull))
	srv.Register("ShardKV.Delete", rpc.Typed(kv.Delete))
}

func (kv *ShardKV) Kill() {
	kv.dead.Store(true)
	kv.rf.Kill()
}

func (kv *ShardKV) killed() bool { return kv.dead.Load() }

// ---------- RPC handlers ----------

func (kv *ShardKV) Do(args *ClientArgs, reply *ClientReply) {
	kv.mu.Lock()
	if !kv.canServe(Key2Shard(args.Key)) {
		kv.mu.Unlock()
		reply.Err = ErrWrongGroup
		return
	}
	kv.mu.Unlock()
	r := kv.submit(Command{Type: CmdClient, Kind: args.Kind, Key: args.Key, Value: args.Value,
		ClientID: args.ClientID, Seq: args.Seq})
	reply.Err, reply.Value = r.err, r.value
}

// Pull hands shard data to the group that owns it in the next config. It answers only
// once this group has itself reached that config, so the data is final.
func (kv *ShardKV) Pull(args *PullArgs, reply *PullReply) {
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.current.Num < args.ConfigNum {
		reply.Err = ErrNotReady
		return
	}
	reply.Shards = make(map[int]map[string]string, len(args.ShardIDs))
	for _, s := range args.ShardIDs {
		reply.Shards[s] = kv.shards[s].clone().Data
	}
	reply.LastSeq = make(map[int64]int64, len(kv.lastSeq))
	for c, seq := range kv.lastSeq {
		reply.LastSeq[c] = seq
	}
	reply.ConfigNum, reply.Err = args.ConfigNum, OK
}

func (kv *ShardKV) Delete(args *DeleteArgs, reply *DeleteReply) {
	if _, isLeader := kv.rf.GetState(); !isLeader {
		reply.Err = ErrWrongLeader
		return
	}
	kv.mu.Lock()
	if kv.current.Num > args.ConfigNum {
		kv.mu.Unlock()
		reply.Err = OK
		return
	}
	kv.mu.Unlock()
	r := kv.submit(Command{Type: CmdDeleteShards, ConfigNum: args.ConfigNum, ShardIDs: args.ShardIDs})
	reply.Err = r.err
}

func (kv *ShardKV) canServe(shard int) bool {
	st := kv.shards[shard].State
	return kv.current.Shards[shard] == kv.gid && (st == Serving || st == GCing)
}

func (kv *ShardKV) submit(cmd Command) applied {
	index, term, isLeader := kv.rf.Start(cmd)
	if !isLeader {
		return applied{err: ErrWrongLeader}
	}
	kv.mu.Lock()
	ch := make(chan applied, 1)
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
			return applied{err: ErrWrongLeader}
		}
		return r
	case <-time.After(waitTimeout):
		return applied{err: ErrTimeout}
	}
}

// ---------- apply ----------

func (kv *ShardKV) applyLoop() {
	for msg := range kv.applyCh {
		if kv.killed() {
			return
		}
		kv.mu.Lock()
		if msg.SnapshotValid {
			if msg.SnapshotIndex > kv.lastApplied {
				kv.restore(msg.Snapshot)
				kv.lastApplied = msg.SnapshotIndex
			}
			kv.mu.Unlock()
			continue
		}
		if !msg.CommandValid || msg.CommandIndex <= kv.lastApplied {
			kv.mu.Unlock()
			continue
		}
		kv.lastApplied = msg.CommandIndex
		cmd := msg.Command.(Command)

		var r applied
		switch cmd.Type {
		case CmdClient:
			r = kv.applyClient(cmd)
		case CmdConfig:
			kv.applyConfig(cmd.Config)
			r.err = OK
		case CmdInsertShards:
			kv.applyInsert(cmd)
			r.err = OK
		case CmdDeleteShards:
			kv.applyDelete(cmd)
			r.err = OK
		}
		r.term = msg.CommandTerm
		if ch, ok := kv.waiters[msg.CommandIndex]; ok {
			ch <- r
		}
		if kv.maxState > 0 && kv.persist.RaftStateSize() >= kv.maxState {
			kv.rf.Snapshot(msg.CommandIndex, kv.encode())
		}
		kv.mu.Unlock()
	}
}

func (kv *ShardKV) applyClient(cmd Command) applied {
	shard := Key2Shard(cmd.Key)
	if !kv.canServe(shard) {
		return applied{err: ErrWrongGroup}
	}
	data := kv.shards[shard].Data
	if cmd.Kind == "Get" {
		v, ok := data[cmd.Key]
		if !ok {
			return applied{err: ErrNoKey}
		}
		return applied{err: OK, value: v}
	}
	if cmd.Seq > kv.lastSeq[cmd.ClientID] {
		kv.lastSeq[cmd.ClientID] = cmd.Seq
		if cmd.Kind == "Put" {
			data[cmd.Key] = cmd.Value
		} else {
			data[cmd.Key] += cmd.Value
		}
	}
	return applied{err: OK}
}

func (kv *ShardKV) applyConfig(next shardctrler.Config) {
	if next.Num != kv.current.Num+1 {
		return
	}
	for s := 0; s < shardctrler.NShards; s++ {
		was, now := kv.current.Shards[s], next.Shards[s]
		switch {
		case was != kv.gid && now == kv.gid:
			if was == 0 {
				kv.shards[s].State = Serving // brand-new shard, nothing to fetch
			} else {
				kv.shards[s].State = Pulling
			}
		case was == kv.gid && now != kv.gid:
			if now == 0 {
				kv.shards[s] = &Shard{State: Serving, Data: map[string]string{}}
			} else {
				kv.shards[s].State = BePulling
			}
		}
	}
	kv.previous = kv.current
	kv.current = next.Clone()
}

func (kv *ShardKV) applyInsert(cmd Command) {
	if cmd.ConfigNum != kv.current.Num {
		return
	}
	for s, data := range cmd.Shards {
		if kv.shards[s].State != Pulling {
			continue
		}
		sh := &Shard{State: GCing, Data: make(map[string]string, len(data))}
		for k, v := range data {
			sh.Data[k] = v
		}
		kv.shards[s] = sh
	}
	for c, seq := range cmd.LastSeq {
		if seq > kv.lastSeq[c] {
			kv.lastSeq[c] = seq
		}
	}
}

func (kv *ShardKV) applyDelete(cmd Command) {
	if cmd.ConfigNum != kv.current.Num {
		return
	}
	for _, s := range cmd.ShardIDs {
		switch kv.shards[s].State {
		case BePulling:
			kv.shards[s] = &Shard{State: Serving, Data: map[string]string{}}
		case GCing:
			kv.shards[s].State = Serving
		}
	}
}

// ---------- background work on the leader ----------

func (kv *ShardKV) leaderLoop(_ string, fn func()) {
	for !kv.killed() {
		if _, isLeader := kv.rf.GetState(); isLeader {
			fn()
		}
		time.Sleep(pollInterval)
	}
}

// pollConfig moves to the next config only after every shard has finished moving.
func (kv *ShardKV) pollConfig() {
	kv.mu.Lock()
	for _, sh := range kv.shards {
		if sh.State != Serving {
			kv.mu.Unlock()
			return
		}
	}
	nextNum := kv.current.Num + 1
	kv.mu.Unlock()

	next := kv.ctrler.Query(nextNum)
	if next.Num == nextNum {
		kv.rf.Start(Command{Type: CmdConfig, Config: next})
	}
}

// shardsByPrevOwner groups shards in a given state by the group that held them in the
// previous config.
func (kv *ShardKV) shardsByPrevOwner(state ShardState) map[int][]int {
	out := map[int][]int{}
	for s, sh := range kv.shards {
		if sh.State == state {
			gid := kv.previous.Shards[s]
			out[gid] = append(out[gid], s)
		}
	}
	return out
}

func (kv *ShardKV) pullShards() {
	kv.mu.Lock()
	groups := kv.shardsByPrevOwner(Pulling)
	num := kv.current.Num
	prev := kv.previous.Clone()
	kv.mu.Unlock()

	var wg sync.WaitGroup
	for gid, ids := range groups {
		wg.Add(1)
		go func(servers []string, ids []int) {
			defer wg.Done()
			args := PullArgs{ConfigNum: num, ShardIDs: ids}
			for _, name := range servers {
				var reply PullReply
				if kv.makeEnd(name).Call("ShardKV.Pull", &args, &reply) && reply.Err == OK {
					kv.rf.Start(Command{Type: CmdInsertShards, ConfigNum: num,
						Shards: reply.Shards, LastSeq: reply.LastSeq})
					return
				}
			}
		}(prev.Groups[gid], ids)
	}
	wg.Wait()
}

func (kv *ShardKV) gcShards() {
	kv.mu.Lock()
	groups := kv.shardsByPrevOwner(GCing)
	num := kv.current.Num
	prev := kv.previous.Clone()
	kv.mu.Unlock()

	var wg sync.WaitGroup
	for gid, ids := range groups {
		wg.Add(1)
		go func(servers []string, ids []int) {
			defer wg.Done()
			args := DeleteArgs{ConfigNum: num, ShardIDs: ids}
			for _, name := range servers {
				var reply DeleteReply
				if kv.makeEnd(name).Call("ShardKV.Delete", &args, &reply) && reply.Err == OK {
					kv.rf.Start(Command{Type: CmdDeleteShards, ConfigNum: num, ShardIDs: ids})
					return
				}
			}
		}(prev.Groups[gid], ids)
	}
	wg.Wait()
}

// ---------- snapshots ----------

func (kv *ShardKV) encode() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	_ = enc.Encode(kv.shards)
	_ = enc.Encode(kv.lastSeq)
	_ = enc.Encode(kv.current)
	_ = enc.Encode(kv.previous)
	return buf.Bytes()
}

func (kv *ShardKV) restore(data []byte) {
	if len(data) == 0 {
		return
	}
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	var shards map[int]*Shard
	var lastSeq map[int64]int64
	var cur, prev shardctrler.Config
	if dec.Decode(&shards) != nil || dec.Decode(&lastSeq) != nil ||
		dec.Decode(&cur) != nil || dec.Decode(&prev) != nil {
		panic("shardkv: corrupt snapshot")
	}
	kv.shards, kv.lastSeq, kv.current, kv.previous = shards, lastSeq, cur, prev
	for _, sh := range kv.shards {
		if sh.Data == nil {
			sh.Data = map[string]string{}
		}
	}
}
