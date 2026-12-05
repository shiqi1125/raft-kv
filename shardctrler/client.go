package shardctrler

import (
	"crypto/rand"
	"math/big"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
)

type Clerk struct {
	servers  []rpc.ClientEnd
	clientID int64
	seq      int64
	leader   int
}

func MakeClerk(servers []rpc.ClientEnd) *Clerk {
	n, _ := rand.Int(rand.Reader, big.NewInt(int64(1)<<62))
	return &Clerk{servers: servers, clientID: n.Int64()}
}

func (ck *Clerk) do(op Op) Config {
	ck.seq++
	op.ClientID, op.Seq = ck.clientID, ck.seq
	args := Args{Op: op}
	for {
		var reply Reply
		if ck.servers[ck.leader].Call("ShardCtrler.Do", &args, &reply) && reply.Err == OK {
			return reply.Config
		}
		ck.leader = (ck.leader + 1) % len(ck.servers)
		if ck.leader == 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// Query returns config num, or the latest config when num is -1.
func (ck *Clerk) Query(num int) Config { return ck.do(Op{Kind: OpQuery, Num: num}) }

func (ck *Clerk) Join(servers map[int][]string) { ck.do(Op{Kind: OpJoin, Servers: servers}) }
func (ck *Clerk) Leave(gids []int)              { ck.do(Op{Kind: OpLeave, GIDs: gids}) }
func (ck *Clerk) Move(shard, gid int)           { ck.do(Op{Kind: OpMove, Shard: shard, GID: gid}) }
