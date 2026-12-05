package shardkv

import (
	"crypto/rand"
	"math/big"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/shardctrler"
)

// Clerk routes each key to the group that owns its shard, refreshing the config from
// the controller whenever a group says it is the wrong one.
type Clerk struct {
	ctrler   *shardctrler.Clerk
	config   shardctrler.Config
	makeEnd  func(string) rpc.ClientEnd
	clientID int64
	seq      int64
	leaders  map[int]int
}

func MakeClerk(ctrlers []rpc.ClientEnd, makeEnd func(string) rpc.ClientEnd) *Clerk {
	n, _ := rand.Int(rand.Reader, big.NewInt(int64(1)<<62))
	ck := &Clerk{
		ctrler:   shardctrler.MakeClerk(ctrlers),
		makeEnd:  makeEnd,
		clientID: n.Int64(),
		leaders:  map[int]int{},
	}
	ck.config = ck.ctrler.Query(-1)
	return ck
}

func (ck *Clerk) do(kind, key, value string) string {
	ck.seq++
	args := ClientArgs{Kind: kind, Key: key, Value: value, ClientID: ck.clientID, Seq: ck.seq}
	for {
		gid := ck.config.Shards[Key2Shard(key)]
		if servers, ok := ck.config.Groups[gid]; ok {
			start := ck.leaders[gid]
			for i := 0; i < len(servers); i++ {
				si := (start + i) % len(servers)
				var reply ClientReply
				ok := ck.makeEnd(servers[si]).Call("ShardKV.Do", &args, &reply)
				if ok && (reply.Err == OK || reply.Err == ErrNoKey) {
					ck.leaders[gid] = si
					return reply.Value
				}
				if ok && reply.Err == ErrWrongGroup {
					break
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
		ck.config = ck.ctrler.Query(-1)
	}
}

func (ck *Clerk) Get(key string) string    { return ck.do("Get", key, "") }
func (ck *Clerk) Put(key, value string)    { ck.do("Put", key, value) }
func (ck *Clerk) Append(key, value string) { ck.do("Append", key, value) }
