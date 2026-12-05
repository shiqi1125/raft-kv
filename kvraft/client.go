package kvraft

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

func nrand() int64 {
	n, _ := rand.Int(rand.Reader, big.NewInt(int64(1)<<62))
	return n.Int64()
}

func MakeClerk(servers []rpc.ClientEnd) *Clerk {
	return &Clerk{servers: servers, clientID: nrand()}
}

// Get returns the current value for key, or "" if it does not exist. It keeps trying
// until some server answers as leader.
func (ck *Clerk) Get(key string) string {
	ck.seq++
	args := GetArgs{Key: key, ClientID: ck.clientID, Seq: ck.seq}
	for {
		var reply GetReply
		ok := ck.servers[ck.leader].Call("KV.Get", &args, &reply)
		if ok && (reply.Err == OK || reply.Err == ErrNoKey) {
			return reply.Value
		}
		ck.next(ok, reply.Err)
	}
}

func (ck *Clerk) putAppend(key, value string, kind OpKind) {
	ck.seq++
	args := PutAppendArgs{Kind: kind, Key: key, Value: value, ClientID: ck.clientID, Seq: ck.seq}
	for {
		var reply PutAppendReply
		ok := ck.servers[ck.leader].Call("KV.PutAppend", &args, &reply)
		if ok && reply.Err == OK {
			return
		}
		ck.next(ok, reply.Err)
	}
}

func (ck *Clerk) next(ok bool, err Err) {
	if !ok || err == ErrWrongLeader || err == ErrTimeout {
		ck.leader = (ck.leader + 1) % len(ck.servers)
		if ck.leader == 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func (ck *Clerk) Put(key, value string)    { ck.putAppend(key, value, OpPut) }
func (ck *Clerk) Append(key, value string) { ck.putAppend(key, value, OpAppend) }
