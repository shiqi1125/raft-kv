// Package shardctrler is a small Raft-replicated service that stores the sequence of
// shard configurations. Join, Leave and Move create new configurations; rebalancing
// moves the fewest shards needed to keep groups within one shard of each other.
package shardctrler

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/raft"
)

type waitResult struct {
	term   int
	config Config
}

type ShardCtrler struct {
	mu      sync.Mutex
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    atomic.Bool

	configs     []Config
	lastSeq     map[int64]int64
	lastApplied int
	waiters     map[int]chan waitResult
}

func StartServer(peers []rpc.ClientEnd, me int, persister raft.Persister) *ShardCtrler {
	sc := &ShardCtrler{
		applyCh: make(chan raft.ApplyMsg),
		configs: []Config{{Groups: map[int][]string{}}},
		lastSeq: make(map[int64]int64),
		waiters: make(map[int]chan waitResult),
	}
	sc.rf = raft.Make(peers, me, persister, sc.applyCh)
	go sc.applyLoop()
	return sc
}

func (sc *ShardCtrler) Register(srv *rpc.Server) {
	sc.rf.Register(srv)
	srv.Register("ShardCtrler.Do", rpc.Typed(sc.Do))
}

func (sc *ShardCtrler) Kill() {
	sc.dead.Store(true)
	sc.rf.Kill()
}

func (sc *ShardCtrler) Do(args *Args, reply *Reply) {
	index, term, isLeader := sc.rf.Start(args.Op)
	if !isLeader {
		reply.Err = ErrWrongLeader
		return
	}
	sc.mu.Lock()
	ch := make(chan waitResult, 1)
	sc.waiters[index] = ch
	sc.mu.Unlock()
	defer func() {
		sc.mu.Lock()
		delete(sc.waiters, index)
		sc.mu.Unlock()
	}()

	select {
	case r := <-ch:
		if r.term != term {
			reply.Err = ErrWrongLeader
			return
		}
		reply.Err, reply.Config = OK, r.config
	case <-time.After(800 * time.Millisecond):
		reply.Err = ErrTimeout
	}
}

func (sc *ShardCtrler) applyLoop() {
	for msg := range sc.applyCh {
		if sc.dead.Load() {
			return
		}
		if !msg.CommandValid {
			continue
		}
		sc.mu.Lock()
		if msg.CommandIndex <= sc.lastApplied {
			sc.mu.Unlock()
			continue
		}
		sc.lastApplied = msg.CommandIndex
		op := msg.Command.(Op)
		cfg := sc.apply(op)
		if ch, ok := sc.waiters[msg.CommandIndex]; ok {
			ch <- waitResult{term: msg.CommandTerm, config: cfg}
		}
		sc.mu.Unlock()
	}
}

func (sc *ShardCtrler) apply(op Op) Config {
	if op.Kind == OpQuery {
		if op.Num < 0 || op.Num >= len(sc.configs) {
			return sc.configs[len(sc.configs)-1].Clone()
		}
		return sc.configs[op.Num].Clone()
	}
	if op.Seq <= sc.lastSeq[op.ClientID] {
		return Config{}
	}
	sc.lastSeq[op.ClientID] = op.Seq

	next := sc.configs[len(sc.configs)-1].Clone()
	next.Num++
	switch op.Kind {
	case OpJoin:
		for gid, servers := range op.Servers {
			next.Groups[gid] = append([]string(nil), servers...)
		}
		rebalance(&next)
	case OpLeave:
		for _, gid := range op.GIDs {
			delete(next.Groups, gid)
			for s, owner := range next.Shards {
				if owner == gid {
					next.Shards[s] = 0
				}
			}
		}
		rebalance(&next)
	case OpMove:
		next.Shards[op.Shard] = op.GID
	}
	sc.configs = append(sc.configs, next)
	return Config{}
}

// rebalance assigns orphaned shards and evens out load, moving as few shards as it
// can. Group ids are sorted so every replica computes the same result.
func rebalance(cfg *Config) {
	if len(cfg.Groups) == 0 {
		cfg.Shards = [NShards]int{}
		return
	}
	gids := make([]int, 0, len(cfg.Groups))
	for gid := range cfg.Groups {
		gids = append(gids, gid)
	}
	sort.Ints(gids)

	owned := make(map[int][]int, len(gids))
	var free []int
	for s, gid := range cfg.Shards {
		if _, ok := cfg.Groups[gid]; ok {
			owned[gid] = append(owned[gid], s)
		} else {
			free = append(free, s)
		}
	}

	// Order groups by load, heaviest first, ties broken by gid.
	byLoad := func() {
		sort.SliceStable(gids, func(i, j int) bool {
			if len(owned[gids[i]]) != len(owned[gids[j]]) {
				return len(owned[gids[i]]) > len(owned[gids[j]])
			}
			return gids[i] < gids[j]
		})
	}

	target := NShards / len(gids)
	extra := NShards % len(gids)
	byLoad()
	for i, gid := range gids {
		want := target
		if i < extra {
			want++
		}
		if len(owned[gid]) > want {
			free = append(free, owned[gid][want:]...)
			owned[gid] = owned[gid][:want]
		}
	}
	byLoad()
	for i, gid := range gids {
		want := target
		if i < extra {
			want++
		}
		for len(owned[gid]) < want && len(free) > 0 {
			owned[gid] = append(owned[gid], free[0])
			free = free[1:]
		}
	}
	for gid, shards := range owned {
		for _, s := range shards {
			cfg.Shards[s] = gid
		}
	}
}
