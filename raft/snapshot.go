package raft

// Snapshot is called by the service once it has saved its state through index. Raft
// discards the log up to that point and keeps the snapshot alongside its own state.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastIncludedIndex || index > rf.commitIndex {
		return
	}
	newLog := make([]LogEntry, 0, rf.lastIndex()-index+1)
	newLog = append(newLog, LogEntry{Term: rf.term(index)})
	newLog = append(newLog, rf.log[index-rf.lastIncludedIndex+1:]...)
	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.persist(snapshot)
}

func (rf *Raft) sendSnapshot(peer int) {
	rf.mu.Lock()
	if rf.role != Leader {
		rf.mu.Unlock()
		return
	}
	args := InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderID:          rf.me,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.log[0].Term,
		Data:              rf.persister.ReadSnapshot(),
	}
	rf.mu.Unlock()

	var reply InstallSnapshotReply
	if !rf.peers[peer].Call("Raft.InstallSnapshot", &args, &reply) {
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
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
	}
	rf.nextIndex[peer] = rf.matchIndex[peer] + 1
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm || rf.role != Follower {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	rf.resetElectionTimer()

	if args.LastIncludedIndex <= rf.commitIndex {
		rf.persist(nil)
		return
	}

	// Keep any log suffix that agrees with the snapshot; otherwise drop the whole log.
	if args.LastIncludedIndex < rf.lastIndex() && rf.term(args.LastIncludedIndex) == args.LastIncludedTerm {
		suffix := rf.log[args.LastIncludedIndex-rf.lastIncludedIndex+1:]
		rf.log = append([]LogEntry{{Term: args.LastIncludedTerm}}, suffix...)
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex
	rf.persist(args.Data)

	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.applyCond.Broadcast()
}
