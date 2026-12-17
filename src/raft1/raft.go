package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	"bytes"
	"sort"

	//	"bytes"
	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"
	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	applyCh chan raftapi.ApplyMsg
	//persist state
	currentTerm       int
	votedFor          int        //-1 means haven't vote
	log               []LogEntry // log[0] is the entry at lastIncludedIndex
	snapshot          []byte
	lastIncludedIndex int
	lastIncludedTerm  int

	//volatile state
	state             int //0:follower 1：candidate 2:leader
	lastElectionReset time.Time
	commitIndex       int
	lastApplied       int
	//leader volatile
	nextIndex  []int
	matchIndex []int
	//peer
	triggers             []chan struct{}
	applyCond            *sync.Cond
	pendingSnapshot      bool
	pendingSnapshotData  []byte
	pendingSnapshotIndex int
	pendingSnapshotTerm  int
}
type LogEntry struct {
	Term    int
	Command interface{}
}

const (
	Follower = iota
	Candidate
	Leader
)
const (
	HeartbeatInterval  = 100 * time.Millisecond
	ElectionTimeoutMin = 300
	ElectionTimeoutMax = 600
)

func randElectionTimeout() time.Duration {
	ms := ElectionTimeoutMin + rand.Int63n(ElectionTimeoutMax-ElectionTimeoutMin)
	return time.Duration(ms) * time.Millisecond
}

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) entryAt(index int) LogEntry {
	return rf.log[index-rf.lastIncludedIndex]
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	e.Encode(rf.lastIncludedIndex)
	e.Encode(rf.lastIncludedTerm)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, rf.snapshot)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogEntry
	var lastIncludedIndex, lastIncludedTerm int
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil ||
		d.Decode(&lastIncludedIndex) != nil ||
		d.Decode(&lastIncludedTerm) != nil {
		panic("readPersist: decode error")
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log
		rf.lastIncludedIndex = lastIncludedIndex
		rf.lastIncludedTerm = lastIncludedTerm
	}
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastIncludedIndex || index > rf.lastApplied {
		return
	}

	term := rf.entryAt(index).Term
	offset := index - rf.lastIncludedIndex
	newLog := make([]LogEntry, len(rf.log)-offset)
	copy(newLog, rf.log[offset:])
	newLog[0].Command = nil
	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.snapshot = append([]byte(nil), snapshot...)
	rf.persist()
}

func (rf *Raft) resetElectionTimer() {
	rf.lastElectionReset = time.Now()
}

func (rf *Raft) toFollower(term int) {
	rf.currentTerm = term
	rf.state = Follower
	rf.votedFor = -1
	rf.persist() // 3C
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term > rf.currentTerm {
		rf.toFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		return
	}
	//select restriction for log
	lastIdx := rf.lastLogIndex()
	lastTerm := rf.entryAt(lastIdx).Term
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)
	if !upToDate {
		return
	}
	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		rf.votedFor = args.CandidateId
		rf.persist() //3C
		reply.VoteGranted = true
		rf.lastElectionReset = time.Now()
	}
	//reply.Term = rf.currentTerm
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	rf.currentTerm++
	rf.state = Candidate
	rf.votedFor = rf.me
	rf.lastElectionReset = time.Now()
	rf.persist() //3C
	term := rf.currentTerm
	rf.mu.Unlock()
	//lastIdx := len(rf.log) - 1
	/*
		args := &RequestVoteArgs{
			Term:         term,
			CandidateId:  rf.me,
			LastLogIndex: lastIdx,
			LastLogTerm:  rf.log[lastIdx].Term,
		}
	*/
	votes := 1
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(i int) {
			//args := &RequestVoteArgs{Term: term, CandidateId: rf.me}(3A)
			rf.mu.Lock()
			if rf.currentTerm != term || rf.state != Candidate {
				rf.mu.Unlock()
				return
			}
			lastIdx := rf.lastLogIndex()
			args := &RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastIdx,
				LastLogTerm:  rf.entryAt(lastIdx).Term,
			}
			rf.mu.Unlock()
			reply := &RequestVoteReply{}
			if !rf.sendRequestVote(i, args, reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if reply.Term > rf.currentTerm {
				rf.toFollower(reply.Term)
				return
			}
			if rf.currentTerm != term || rf.state != Candidate {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes > len(rf.peers)/2 {
					//rf.state = Leader
					//rf.lastElectionReset = time.Now()
					//go rf.broadcastHeartbeat(term)(3A)
					rf.becomeLeader(term)
				}
			}
		}(i)
	}
}

// initialize nextIndex and matchIndex
func (rf *Raft) becomeLeader(term int) {
	if rf.state == Leader || rf.currentTerm != term {
		return
	}
	rf.state = Leader
	rf.lastElectionReset = time.Now()
	n := len(rf.peers)
	rf.nextIndex = make([]int, n)
	rf.matchIndex = make([]int, n)
	for i := 0; i < n; i++ {
		rf.nextIndex[i] = rf.lastLogIndex() + 1
	}
	//rf.nextIndex[rf.me] = len(rf.log)
	rf.matchIndex[rf.me] = rf.lastLogIndex()
	rf.signalAll()
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}
type AppendEntriesReply struct {
	Term    int
	Success bool
	//fast retreat
	XTerm  int //conflict position of follower -1: F's log is too short
	XIndex int
	XLen   int //follower's last log index plus one
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false
	//case 1 : term smaller,Fake Leader
	if args.Term < rf.currentTerm {
		return
	}
	//legal Leader,retreat to follower
	//rf.state = Follower
	if args.Term > rf.currentTerm {
		rf.toFollower(args.Term)
		//rf.persist() //3C
	} else {
		rf.state = Follower
	}
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm //term over unified assignment
	//case 2 : PrevLogIndex not exit or term don't match,fast retreat
	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.XTerm = -1
		reply.XLen = rf.lastIncludedIndex + 1
		return
	}
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.XTerm = -1
		reply.XLen = rf.lastLogIndex() + 1
		return
	}
	if rf.entryAt(args.PrevLogIndex).Term != args.PrevLogTerm {
		reply.XTerm = rf.entryAt(args.PrevLogIndex).Term
		i := args.PrevLogIndex
		for i > rf.lastIncludedIndex && rf.entryAt(i-1).Term == reply.XTerm {
			i--
		}
		reply.XIndex = i
		reply.XLen = rf.lastLogIndex() + 1
		return
	}
	//case 3 : cut down confliction,then append
	for i, e := range args.Entries {
		pos := args.PrevLogIndex + 1 + i
		if pos > rf.lastLogIndex() {
			rf.log = append(rf.log, e)
		} else if rf.entryAt(pos).Term != e.Term {
			offset := pos - rf.lastIncludedIndex
			rf.log = append(rf.log[:offset], args.Entries[i:]...)
			break
		}
	}
	if len(args.Entries) > 0 {
		rf.persist() //3c
	}
	//case 4 : update commitIndex
	if args.LeaderCommit > rf.commitIndex {
		last := rf.lastLogIndex()
		if args.LeaderCommit < last {
			last = args.LeaderCommit
		}
		rf.commitIndex = last
		rf.applyCond.Signal()
	}
	//reply.Term = rf.currentTerm (Move to the top)
	reply.Success = true
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.toFollower(args.Term)
	} else {
		rf.state = Follower
	}
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndex() &&
		rf.entryAt(args.LastIncludedIndex).Term == args.LastIncludedTerm {
		offset := args.LastIncludedIndex - rf.lastIncludedIndex
		newLog := make([]LogEntry, len(rf.log)-offset)
		copy(newLog, rf.log[offset:])
		newLog[0].Command = nil
		rf.log = newLog
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = append([]byte(nil), args.Data...)
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	rf.persist()

	if args.LastIncludedIndex > rf.lastApplied {
		rf.pendingSnapshot = true
		rf.pendingSnapshotData = append([]byte(nil), args.Data...)
		rf.pendingSnapshotIndex = args.LastIncludedIndex
		rf.pendingSnapshotTerm = args.LastIncludedTerm
		rf.applyCond.Signal()
	}
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

func (rf *Raft) sendInstallSnapshot(server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	return rf.peers[server].Call("Raft.InstallSnapshot", args, reply)
}

// func (rf *Raft) signalReplicate(peer int) { }
func (rf *Raft) signalAll() {
	for i := range rf.triggers {
		if i != rf.me {
			select {
			case rf.triggers[i] <- struct{}{}:
			default:
			}
		}
	}
}

func (rf *Raft) replicator(peer int) {
	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-rf.triggers[peer]:
		case <-ticker.C:
		}
		// Do not wait for an earlier RPC reply here.  In the Figure 8
		// long-reordering test a reply may be delayed for seconds; serializing
		// RPCs per follower makes log backtracking take longer than the test's
		// final agreement window.  replicateOnce validates term/state again
		// before applying its reply, so delayed replies are harmless.
		go rf.replicateOnce(peer)
	}
}

func (rf *Raft) replicateOnce(peer int) {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	term := rf.currentTerm
	if rf.nextIndex[peer] <= rf.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term:              term,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              append([]byte(nil), rf.snapshot...),
		}
		rf.mu.Unlock()
		reply := &InstallSnapshotReply{}
		ok := rf.sendInstallSnapshot(peer, args, reply)
		rf.mu.Lock()
		if !ok || rf.state != Leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}
		if reply.Term > rf.currentTerm {
			rf.toFollower(reply.Term)
			rf.mu.Unlock()
			return
		}
		if rf.matchIndex[peer] < args.LastIncludedIndex {
			rf.matchIndex[peer] = args.LastIncludedIndex
		}
		if rf.nextIndex[peer] < args.LastIncludedIndex+1 {
			rf.nextIndex[peer] = args.LastIncludedIndex + 1
		}
		select {
		case rf.triggers[peer] <- struct{}{}:
		default:
		}
		rf.mu.Unlock()
		return
	}
	prevIndex := rf.nextIndex[peer] - 1
	if prevIndex > rf.lastLogIndex() {
		rf.mu.Unlock()
		return
	}
	//entries := make([]LogEntry, len(rf.log)-prevIndex-1)
	//copy(entries, rf.log[prevIndex+1:])
	var entries []LogEntry
	if prevIndex < rf.lastLogIndex() {
		start := prevIndex + 1 - rf.lastIncludedIndex
		entries = make([]LogEntry, len(rf.log)-start)
		copy(entries, rf.log[start:])
	}
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderId:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  rf.entryAt(prevIndex).Term,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()
	reply := &AppendEntriesReply{}
	ok := rf.sendAppendEntries(peer, args, reply)
	rf.mu.Lock()
	if !ok || rf.state != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}
	if reply.Term > rf.currentTerm {
		rf.toFollower(reply.Term)
		rf.mu.Unlock()
		return
	}
	if reply.Success {
		newMatch := prevIndex + len(entries)
		newNext := newMatch + 1
		if newMatch > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatch
		}
		if newNext > rf.nextIndex[peer] {
			rf.nextIndex[peer] = newNext
		}
		rf.advanceCommitIndex()
	} else {
		// Ignore a rejection for an RPC whose nextIndex has already
		// been superseded by a successful, newer RPC.
		if rf.nextIndex[peer] <= args.PrevLogIndex+1 {
			rf.backupNextIndex(peer, reply)
			select {
			case rf.triggers[peer] <- struct{}{}:
			default:
			}
		}
	}
	rf.mu.Unlock()
}

func (rf *Raft) backupNextIndex(peer int, reply *AppendEntriesReply) {
	var next int
	if reply.XTerm == -1 {
		next = reply.XLen
	} else {
		//if leader has XTerm?
		i := rf.lastLogIndex()
		for i > rf.lastIncludedIndex && rf.entryAt(i).Term != reply.XTerm {
			i--
		}
		if rf.entryAt(i).Term == reply.XTerm {
			next = i + 1
		} else {
			next = reply.XIndex //retreat to F's XTerm
		}
	}
	if next >= rf.nextIndex[peer] {
		next = rf.nextIndex[peer] - 1
	}
	minNext := rf.lastIncludedIndex
	if minNext < 1 {
		minNext = 1
	}
	if next < minNext {
		next = minNext
	}
	rf.nextIndex[peer] = next
}

// commit new commitIndex
func (rf *Raft) advanceCommitIndex() {
	if rf.state != Leader {
		return
	}
	n := len(rf.matchIndex)
	tmp := make([]int, n)
	copy(tmp, rf.matchIndex)
	sort.Ints(tmp)
	// A strict majority must have replicated N. With ascending indices the
	// largest such value is the first element of the top quorum entries.
	quorum := n/2 + 1
	N := tmp[n-quorum]
	if N > rf.commitIndex && N <= rf.lastLogIndex() && rf.entryAt(N).Term == rf.currentTerm {
		rf.commitIndex = N
		rf.applyCond.Signal()
	}
}

// send logs to applyCh in order
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for {
		for !rf.pendingSnapshot && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.pendingSnapshot {
			msg := raftapi.ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.pendingSnapshotData,
				SnapshotTerm:  rf.pendingSnapshotTerm,
				SnapshotIndex: rf.pendingSnapshotIndex,
			}
			rf.lastApplied = rf.pendingSnapshotIndex
			rf.pendingSnapshot = false
			rf.mu.Unlock()
			rf.applyCh <- msg
			rf.mu.Lock()
			continue
		}
		rf.lastApplied++
		idx := rf.lastApplied
		msg := raftapi.ApplyMsg{
			CommandValid: true,
			Command:      rf.entryAt(idx).Command,
			CommandIndex: idx,
		}
		rf.mu.Unlock()
		rf.applyCh <- msg //without lock
		rf.mu.Lock()
	}
}

// Start /*
// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}
	index := rf.lastLogIndex() + 1
	term := rf.currentTerm
	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
	rf.nextIndex[rf.me] = rf.lastLogIndex() + 1
	rf.matchIndex[rf.me] = rf.lastLogIndex()
	rf.persist() //3c
	rf.signalAll()
	return index, term, true
}

func (rf *Raft) ticker() {
	for {
		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		//state, term := rf.state, rf.currentTerm(3A)
		state := rf.state
		rf.mu.Unlock()
		if state == Leader {
			//rf.broadcastHeartbeat(term)(3A)
			time.Sleep(HeartbeatInterval)
			continue
		} else {
			timeout := randElectionTimeout()
			time.Sleep(timeout)
			rf.mu.Lock()
			shouldStart := rf.state != Leader && time.Since(rf.lastElectionReset) >= timeout
			rf.mu.Unlock()
			if shouldStart {
				rf.startElection()
			}
		}
		// pause for a random amount of time between 50 and 350
		// milliseconds.
		//ms := 50 + (rand.Int63() % 300)
		//time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// Make the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.applyCh = applyCh
	// Your initialization code here (3A, 3B, 3C).
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.state = Follower
	rf.lastElectionReset = time.Now()
	rf.log = []LogEntry{{Term: 0}}
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.triggers = make([]chan struct{}, len(peers))
	for i := range rf.triggers {
		rf.triggers[i] = make(chan struct{}, 1)
	}

	// initialize from state persisted before a crash
	rf.snapshot = rf.persister.ReadSnapshot()
	rf.readPersist(persister.ReadRaftState())
	// The service restores this persisted snapshot before Make returns.
	// Raft must therefore apply only entries after its boundary.
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex

	go rf.applier()
	for i := range rf.peers {
		if i != rf.me {
			go rf.replicator(i)
		}
	}
	// start ticker goroutine to start elections
	go rf.ticker()
	return rf
}
