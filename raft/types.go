package raft

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "candidate", "leader"}[r]
}

type LogEntry struct {
	Term    int
	Command any
}

// ApplyMsg is sent on the apply channel for every committed command and for every
// snapshot the service must install.
type ApplyMsg struct {
	CommandValid bool
	Command      any
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply carries conflict hints so the leader can skip a whole term of
// mismatched entries instead of backing up one index per round trip.
type AppendEntriesReply struct {
	Term    int
	Success bool
	XTerm   int // term of the conflicting entry, -1 if the follower log is too short
	XIndex  int // first index the follower has for XTerm
	XLen    int // follower's last log index + 1
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}
