package raft

import "time"

func (rf *Raft) broadcastLocked() {
	rf.lastBroadcast = time.Now()
	for peer := range rf.peers {
		if peer != rf.me {
			go rf.replicateTo(peer)
		}
	}
}

func (rf *Raft) replicateTo(peer int) {
	rf.mu.Lock()
	if rf.role != Leader {
		rf.mu.Unlock()
		return
	}
	if rf.nextIndex[peer] <= rf.lastIncludedIndex {
		rf.mu.Unlock()
		rf.sendSnapshot(peer)
		return
	}
	prev := rf.nextIndex[peer] - 1
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: prev,
		PrevLogTerm:  rf.term(prev),
		Entries:      rf.entriesFrom(prev + 1),
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if !rf.peers[peer].Call("Raft.AppendEntries", &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		rf.persist(nil)
		rf.resetElectionTimer()
		return
	}
	if rf.role != Leader || rf.currentTerm != args.Term {
		return
	}

	if reply.Success {
		match := args.PrevLogIndex + len(args.Entries)
		if match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.advanceCommitLocked()
		return
	}

	// Fast backoff using the follower's conflict hints.
	if reply.XTerm == -1 {
		rf.nextIndex[peer] = reply.XLen
	} else if last := rf.lastIndexOfTerm(reply.XTerm); last > 0 {
		rf.nextIndex[peer] = last + 1
	} else {
		rf.nextIndex[peer] = reply.XIndex
	}
	if rf.nextIndex[peer] < 1 {
		rf.nextIndex[peer] = 1
	}
	go rf.replicateTo(peer)
}

// advanceCommitLocked commits the highest index stored on a majority, but only if that
// entry is from the current term (Raft paper, section 5.4.2).
func (rf *Raft) advanceCommitLocked() {
	floor := rf.commitIndex
	if rf.lastIncludedIndex > floor {
		floor = rf.lastIncludedIndex
	}
	for n := rf.lastIndex(); n > floor; n-- {
		if rf.term(n) != rf.currentTerm {
			break
		}
		count := 0
		for i := range rf.peers {
			if rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm || rf.role != Follower {
		rf.becomeFollower(args.Term)
		rf.persist(nil)
	}
	reply.Term = rf.currentTerm
	rf.resetElectionTimer()

	prevIndex, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries

	// Part of what the leader sent may already be covered by our snapshot.
	if prevIndex < rf.lastIncludedIndex {
		skip := rf.lastIncludedIndex - prevIndex
		if skip >= len(entries) {
			reply.Success = true
			return
		}
		entries = entries[skip:]
		prevIndex = rf.lastIncludedIndex
		prevTerm = rf.term(prevIndex)
	}

	if prevIndex > rf.lastIndex() {
		reply.XTerm = -1
		reply.XLen = rf.lastIndex() + 1
		return
	}
	if rf.term(prevIndex) != prevTerm {
		reply.XTerm = rf.term(prevIndex)
		reply.XIndex = rf.firstIndexOfTerm(reply.XTerm, prevIndex)
		reply.XLen = rf.lastIndex() + 1
		return
	}

	// Append new entries, truncating only on a real conflict so that a delayed,
	// shorter AppendEntries cannot erase entries we already accepted.
	changed := false
	for i, e := range entries {
		idx := prevIndex + 1 + i
		if idx <= rf.lastIndex() {
			if rf.term(idx) == e.Term {
				continue
			}
			rf.log = rf.log[:idx-rf.lastIncludedIndex]
		}
		rf.log = append(rf.log, entries[i:]...)
		changed = true
		break
	}
	if changed {
		rf.persist(nil)
	}

	if args.LeaderCommit > rf.commitIndex {
		lastNew := prevIndex + len(entries)
		newCommit := args.LeaderCommit
		if lastNew < newCommit {
			newCommit = lastNew
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Broadcast()
		}
	}
	reply.Success = true
}
