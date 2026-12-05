package shardkv

import (
	"encoding/gob"
	"hash/fnv"

	"github.com/shiqi1125/raft-kv/shardctrler"
)

type Err string

const (
	OK             Err = "OK"
	ErrNoKey       Err = "ErrNoKey"
	ErrWrongGroup  Err = "ErrWrongGroup"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrNotReady    Err = "ErrNotReady"
	ErrTimeout     Err = "ErrTimeout"
)

// Key2Shard maps a key to its shard.
func Key2Shard(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % shardctrler.NShards)
}

type ShardState int

const (
	Serving   ShardState = iota // owned and up to date
	Pulling                     // owned in the new config, data still on the old owner
	BePulling                   // owned in the old config, waiting for the new owner to fetch it
	GCing                       // pulled and serving, old owner not yet told to delete its copy
)

type Shard struct {
	State ShardState
	Data  map[string]string
}

func (s *Shard) clone() *Shard {
	out := &Shard{State: s.State, Data: make(map[string]string, len(s.Data))}
	for k, v := range s.Data {
		out.Data[k] = v
	}
	return out
}

type CmdType int

const (
	CmdClient CmdType = iota
	CmdConfig
	CmdInsertShards
	CmdDeleteShards
)

// Command is the single type written to the Raft log; Type says which fields matter.
type Command struct {
	Type CmdType

	// CmdClient
	Kind     string // Get, Put, Append
	Key      string
	Value    string
	ClientID int64
	Seq      int64

	// CmdConfig
	Config shardctrler.Config

	// CmdInsertShards / CmdDeleteShards
	ConfigNum int
	Shards    map[int]map[string]string
	LastSeq   map[int64]int64
	ShardIDs  []int
}

type ClientArgs struct {
	Kind     string
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

type ClientReply struct {
	Err   Err
	Value string
}

type PullArgs struct {
	ConfigNum int
	ShardIDs  []int
}

type PullReply struct {
	Err       Err
	ConfigNum int
	Shards    map[int]map[string]string
	LastSeq   map[int64]int64
}

type DeleteArgs struct {
	ConfigNum int
	ShardIDs  []int
}

type DeleteReply struct {
	Err Err
}

func init() {
	gob.Register(Command{})
}
