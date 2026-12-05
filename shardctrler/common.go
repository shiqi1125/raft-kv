package shardctrler

import "encoding/gob"

// NShards is fixed; keys map to shards by hash and shards map to replica groups.
const NShards = 10

// Config is one numbered assignment of shards to groups. Group 0 means unassigned.
type Config struct {
	Num    int
	Shards [NShards]int
	Groups map[int][]string // gid -> server names
}

func (c Config) Clone() Config {
	out := Config{Num: c.Num, Shards: c.Shards, Groups: make(map[int][]string, len(c.Groups))}
	for gid, servers := range c.Groups {
		out.Groups[gid] = append([]string(nil), servers...)
	}
	return out
}

type Err string

const (
	OK             Err = "OK"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
)

type OpKind string

const (
	OpJoin  OpKind = "Join"
	OpLeave OpKind = "Leave"
	OpMove  OpKind = "Move"
	OpQuery OpKind = "Query"
)

type Op struct {
	Kind     OpKind
	Servers  map[int][]string // Join
	GIDs     []int            // Leave
	Shard    int              // Move
	GID      int              // Move
	Num      int              // Query
	ClientID int64
	Seq      int64
}

type Args struct {
	Op Op
}

type Reply struct {
	Err    Err
	Config Config
}

func init() {
	gob.Register(Op{})
}
