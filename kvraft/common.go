package kvraft

import (
	"encoding/gob"
	"time"
)

type Err string

const (
	OK             Err = "OK"
	ErrNoKey       Err = "ErrNoKey"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
)

type OpKind string

const (
	OpGet    OpKind = "Get"
	OpPut    OpKind = "Put"
	OpAppend OpKind = "Append"
)

// Op is what goes into the Raft log. ClientID and Seq let every replica drop
// duplicates when a client retries a request that already committed.
type Op struct {
	Kind     OpKind
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

type GetArgs struct {
	Key      string
	ClientID int64
	Seq      int64
}

type GetReply struct {
	Err   Err
	Value string
}

type PutAppendArgs struct {
	Kind     OpKind
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

type PutAppendReply struct {
	Err Err
}

const applyTimeout = 800 * time.Millisecond

func init() {
	gob.Register(Op{})
}
