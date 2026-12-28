package raft

//
// This is an outline of the API that raft must expose to
// the service (or tester). See comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   Create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   Start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   Each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester) in the same server.
//

import (
	"crypto/rand"
	"cs351/labrpc"
	"fmt"
	"math/big"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// As each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). Set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

type LogEntry struct {
	Cmd  interface{}
	Term int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu    sync.Mutex          // Lock to protect shared access to this peer's state
	peers []*labrpc.ClientEnd // RPC end points of all peers
	me    int                 // This peer's index into peers[]
	dead  int32               // Set by Kill()

	// Your data here (3A, 3B).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain
	nextIndex   []int
	matchIndex  []int
	log         []LogEntry
	term        int
	votedFor    int
	commitIndex int
	lastApplied int
	// is this server a follower, candidate or leader.
	nodeType string
	channel  chan int
	// the channel for this server on which to send commited entries.
	applyc chan ApplyMsg
}

type AppendEntries struct {
	Term         int
	LeaderId     int
	PrevLogIdx   int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// Return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	var term int
	var isleader bool
	// Your code here (3A).

	rf.mu.Lock()
	defer rf.mu.Unlock()

	term = rf.term
	if rf.nodeType == "Leader" {
		isleader = true
	} else {
		isleader = false
	}
	return term, isleader
}

// Example RequestVote RPC arguments structure.
// Field names must start wit  h capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term        int
	CandidateId int
	LastLogIdx  int
	LastLogTerm int
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Decision    bool
	CurrentTerm int
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type AppendReply struct {
	// Your data here (3A).
	Decision     bool
	CurrentTerm  int
	ConflictTerm int // this is to speed up bringing a really outofdate server
	// upto date with the follower.
	ConflictIndex int
}

// Example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	// reject vote if the candidate is old.
	rf.mu.Lock()
	defer rf.mu.Unlock()
	me := rf.me
	if args.Term < rf.term {
		reply.Decision = false
		reply.CurrentTerm = rf.term
		return
	}
	if args.Term > rf.term {
		rf.term = args.Term
		rf.nodeType = "Follower"

		fmt.Printf("server: %d is now follower \n", rf.me)
		// new term, in which this peer has not voted yet.
		rf.votedFor = -1
	}
	reply.CurrentTerm = rf.term

	li := len(rf.log) - 1
	lt := rf.log[li].Term

	u := (args.LastLogTerm > lt) || (args.LastLogTerm == lt && args.LastLogIdx >= li)
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && u {
		reply.Decision = true
		rf.votedFor = args.CandidateId
		select {
		// if this rf is currently a candidate, and waiting for a heartbeat
		// this is a signal to ensure that it does not start voting like itself becoming a candidate.
		case rf.channel <- 1:
		default:
		}
	} else {
		reply.Decision = false
	}
	fmt.Printf("VOTEREQ RECD at: %d, from: %d, said: %t in term: %d \n", me, args.CandidateId, reply.Decision, reply.CurrentTerm)
}

// i have named it heartbeatrpc but it reall
func (rf *Raft) HeartBeatRPC(args *AppendEntries, reply *AppendReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	fmt.Printf("HeartBeat from %d to: %d PrevLogIdx: %d PrevLogTerm: %d \n", args.LeaderId, rf.me, args.PrevLogIdx, args.PrevLogTerm)
	// false if term < current term
	if args.Term < rf.term {
		reply.CurrentTerm = rf.term
		reply.Decision = false
		return
	}
	rf.nodeType = "Follower"
	if args.Term > rf.term {
		rf.term = args.Term
		rf.votedFor = -1
	}

	reply.CurrentTerm = rf.term

	// if no entry exists at prevlogidx
	if args.PrevLogIdx >= len(rf.log) {
		reply.Decision = false
		reply.ConflictTerm = 0
		reply.ConflictIndex = len(rf.log)
		return
	}

	if rf.log[args.PrevLogIdx].Term != args.PrevLogTerm {
		reply.Decision = false
		ct := rf.log[args.PrevLogIdx].Term
		ci := args.PrevLogIdx
		for i := args.PrevLogIdx - 1; i >= 0; i-- {
			if rf.log[i].Term != ct {
				ci = i + 1
				break
			}
		}
		reply.ConflictTerm = ct
		reply.ConflictIndex = ci
		return
	}
	for i, entry := range args.Entries {
		idx := args.PrevLogIdx + 1 + i
		if idx < len(rf.log) {
			if rf.log[idx].Term != entry.Term {
				// if it is a conflicting entry.
				rf.log = rf.log[:idx]
				rf.log = append(rf.log, entry)
			}
		} else {
			// appending logs to servers that are out of date.
			rf.log = append(rf.log, entry)
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		lastIdx := args.PrevLogIdx + len(args.Entries)
		prevCommitIdx := rf.commitIndex + 1
		if args.LeaderCommit < lastIdx {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastIdx
		}

		fmt.Printf("COMMITIDX for follower %d is %d \n", rf.me, rf.commitIndex)
		arr := make([]LogEntry, (rf.commitIndex - prevCommitIdx + 1))
		copy(arr, rf.log[prevCommitIdx:rf.commitIndex+1])
		for i, entry := range arr {
			rf.applyc <- ApplyMsg{
				CommandValid: true,
				Command:      entry.Cmd,
				CommandIndex: prevCommitIdx + i,
			}
		}

	}
	reply.Decision = true
	select {
	case rf.channel <- 1:
	default:
	}
}

// Example HeartBeat RPC handler
func (rf *Raft) HeartBeat(args AppendEntries, reply AppendReply) {
	// Your code here (3A, 3B).
	// heartbeats are always sent by leaders, so the rf sending this
	// must be a leader. It must send an AppendEntries object to each
	// of the peers in rf.peers.

	rf.mu.Lock()
	lper := len(rf.peers)
	me := rf.me
	rf.mu.Unlock()

	for i := 0; i < lper; i++ {
		// send heartbeats to everyone except itself
		if i == me {
			continue
		}
		go func(idx int, req AppendEntries, rep AppendReply, me int) {

			rf.mu.Lock()
			if rf.nodeType != "Leader" {
				// don't send heartbeats if we know that rf is no longer leader
				rf.mu.Unlock()
				return
			}

			req.PrevLogIdx = rf.nextIndex[idx] - 1

			req.PrevLogTerm = rf.log[req.PrevLogIdx].Term
			req.Entries = rf.log[rf.nextIndex[idx]:]

			rf.mu.Unlock()

			rf.peers[idx].Call("Raft.HeartBeatRPC", &req, &rep)

			fmt.Printf("HeartBeat sent, from: %d, to: %d \n", me, idx)

			if rep.Decision == true {
				// we agree that upto prevLogIdx everything matches.
				// send one more RPC to catch it up.

				rf.mu.Lock()

				rf.matchIndex[idx] = req.PrevLogIdx + len(req.Entries)
				rf.nextIndex[idx] = rf.matchIndex[idx] + 1

				rf.mu.Unlock()
			} else {
				rf.mu.Lock()
				if rep.CurrentTerm > rf.term {
					rf.nodeType = "Follower"
					fmt.Printf("server: %d is now follower \n", rf.me)
					rf.term = rep.CurrentTerm
					rf.votedFor = -1
				} else {
					// since decision is false, logs are out of match. We simply
					// decrement nextIndex.
					/*if rf.nextIndex[idx] > 1 {
						rf.nextIndex[idx] -= 1
					}*/
					flag := false
					if rep.ConflictTerm != 0 {
						for i := len(rf.log) - 1; i >= 0; i-- {
							if rf.log[i].Term == rep.ConflictTerm {
								rf.nextIndex[idx] = i + 1
								flag = true
								break
							}
						}
						if flag == false {
							if rep.ConflictIndex > 0 {
								rf.nextIndex[idx] = rep.ConflictIndex
							} else {
								if rf.nextIndex[idx] > 1 {
									rf.nextIndex[idx] -= 1
								}
							}
						}
					} else {
						if rep.ConflictIndex > 0 {
							rf.nextIndex[idx] = rep.ConflictIndex
						} else {
							if rf.nextIndex[idx] > 1 {
								rf.nextIndex[idx] -= 1
							}
						}
					}
				}
				rf.mu.Unlock()
			}
		}(i, args, reply, me)
	}
}

func (rf *Raft) HBBB() {
	// this function is called on the leader who will periodically call HeartBeat
	ticker := time.NewTicker(120 * time.Millisecond)
	defer ticker.Stop()

	// trigger heartbeat RPCs to all peers
	rf.mu.Lock()
	fmt.Printf("Candidate %d is now sending Heartbeats \n", rf.me)
	rf.mu.Unlock()
	// this is a heartbeat protocol, so append entries must be empty

	for rf.killed() == false {
		<-ticker.C
		fmt.Printf("Sending a heartbeat from HBBB \n")
		rf.mu.Lock()
		if rf.nodeType != "Leader" {
			rf.mu.Unlock()
			return // exit if we are no longer leader
		}
		// This is going to be changed in the heartbeat anyways.
		pli := 0
		plt := 0

		arg := AppendEntries{Term: rf.term, LeaderId: rf.me, PrevLogIdx: pli, PrevLogTerm: plt,
			Entries: nil, LeaderCommit: rf.commitIndex}

		rf.mu.Unlock()
		rf.HeartBeat(arg, AppendReply{Decision: false, CurrentTerm: 0, ConflictTerm: 0, ConflictIndex: 0})
	}

}

// Example code to send a RequestVote RPC to a server.
// Server is the index of the target server in rf.peers[].
// Expects RPC arguments in args. Fills in *reply with RPC reply,
// so caller should pass &reply.
//
// The types of the args and reply passed to Call() must be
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
// Look at the comments in ../labrpc/labrpc.go for more details.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// this function will be called async by Start
func (rf *Raft) sendEntries(command interface{}) {
	// rf is the leadeer and command is the newest client entry.
	// send it to every single peer. If we receive a yes on a majority
	// of requests, commit the entry on the leader (update commitIndex)

	rf.mu.Lock()
	lper := len(rf.peers)
	me := rf.me

	// the entry has already been appended to leader log.
	rf.mu.Unlock()

	// How many followers appended the entry to their logs.
	//vLock := sync.Mutex{}

	for i := 0; i < lper; i++ {
		if i == me {
			continue
		}
		go func(idx int, cmd interface{}) {
			rf.mu.Lock()
			if rf.nodeType != "Leader" {
				// don't send heartbeats if we know that rf is no longer leader
				rf.mu.Unlock()
				return
			}
			// this is better than just sending len(log)-1, as
			// nextIndex tells us at the moment how much information needs to be sent
			// to a specific server.
			pli := rf.nextIndex[idx] - 1
			// we have safeguards inside HeartBeat to ensure this indexing is valid.
			plt := rf.log[pli].Term
			entries := rf.log[rf.nextIndex[idx]:]
			args := AppendEntries{Term: rf.term, LeaderId: me, PrevLogIdx: pli, PrevLogTerm: plt, Entries: entries,
				LeaderCommit: rf.commitIndex}
			rep := AppendReply{Decision: false, CurrentTerm: 0, ConflictTerm: 0, ConflictIndex: 0}

			rf.mu.Unlock()

			fmt.Printf("SENDING append entry rpc to %d \n", idx)
			rf.peers[idx].Call("Raft.HeartBeatRPC", &args, &rep)

			rf.mu.Lock()
			fmt.Printf("AppendEntry sent from %d to: %d PrevLogIdx: %d PrevLogTerm: %d Reply: %t \n", rf.me, idx, args.PrevLogIdx, args.PrevLogTerm, rep.Decision)
			//fmt.Printf("LEADER: Current Log Len for %d: %d", rf.me, len(rf.log))

			if rep.Decision == true {
				// we agree that upto prevLogIdx everything matches.
				// update matchIndex.

				//fmt.Printf("pli: %d, ae: %d \n", args.PrevLogIdx, len(args.Entries))
				rf.matchIndex[idx] = args.PrevLogIdx + len(args.Entries)
				rf.nextIndex[idx] = rf.matchIndex[idx] + 1
				fmt.Printf("MatchIndex: %v\n", rf.matchIndex)
				cpy := make([]int, len(rf.peers))
				copy(cpy, rf.matchIndex)
				sort.Ints(cpy)
				var median int
				if len(rf.peers)%2 == 0 {
					median = cpy[len(rf.peers)/2-1]
				} else {
					median = cpy[len(rf.peers)/2]
				}

				//fmt.Printf("HII from %d, median: %d \n", idx, median)
				//fmt.Printf("rf.log[%d].term = %d, rf.term: %d\n", median, rf.log[median].Term, rf.term)

				if rf.log[median].Term == rf.term && median > rf.commitIndex {

					// the new commit idx will be median
					// as know that a majority of servers are atleast upto date
					// with median idx log entries
					first := rf.commitIndex + 1
					rf.commitIndex = median

					fmt.Printf("COMMITTING entries on server %d [LEADER] from %d to %d \n", rf.me, first, median)
					fmt.Printf("COMMIT IDX: %d first: %d median: %d len(rf.log): %d \n", rf.commitIndex, first, median, len(rf.log))
					entries := make([]LogEntry, median-first+1)
					copy(entries, rf.log[first:median+1])
					rf.mu.Unlock()
					for i, entry := range entries {
						rf.applyc <- ApplyMsg{
							CommandValid: true,
							Command:      entry.Cmd,
							CommandIndex: first + i,
						}
					}
				} else {
					rf.mu.Unlock()
				}

			} else {
				if rep.CurrentTerm > rf.term {
					rf.nodeType = "Follower"
					fmt.Printf("server: %d is now follower \n", rf.me)
					rf.term = rep.CurrentTerm
					rf.votedFor = -1
				} else {
					// since decision is false, term is valid hence
					// logs are out of match. We simply
					// decrement nextIndex.
					flag := false
					if rep.ConflictTerm != 0 {
						for i := len(rf.log) - 1; i >= 0; i-- {
							if rf.log[i].Term == rep.ConflictTerm {
								rf.nextIndex[idx] = i + 1
								flag = true
								break
							}
						}
						if flag == false {
							if rep.ConflictIndex > 0 {
								rf.nextIndex[idx] = rep.ConflictIndex
							} else {
								if rf.nextIndex[idx] > 1 {
									rf.nextIndex[idx] -= 1
								}
							}
						}
					} else {
						if rep.ConflictIndex > 0 {
							rf.nextIndex[idx] = rep.ConflictIndex
						} else {
							if rf.nextIndex[idx] > 1 {
								rf.nextIndex[idx] -= 1
							}
						}
					}
				}
				rf.mu.Unlock()
			}
		}(i, command)
	}
}

// The service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. If this
// server isn't the leader, returns false. Otherwise start the
// agreement and return immediately. There is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. Even if the Raft instance has been killed,
// this function should return gracefully.
//
// The first return value is the index that the command will appear at
// if it's ever committed. The second return value is the current
// term. The third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	// what should index be if we know that the cmd is never committed?
	fmt.Printf("Start called \n")
	index := -1
	term := -1
	term, isLeader := rf.GetState()
	if isLeader == false {
		return index, term, false
	}
	rf.mu.Lock()
	rf.log = append(rf.log, LogEntry{Cmd: command, Term: rf.term})
	rf.matchIndex[rf.me] = len(rf.log) - 1
	term = rf.term
	me := rf.me
	// The new command will always end up at the end of the current log.
	index = len(rf.log) - 1
	rf.mu.Unlock()

	fmt.Printf("Sending agreement REQ from server %d [LEADER] \n", me)
	go rf.sendEntries(command)
	return index, term, isLeader
}

// The tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. Your code can use killed() to
// check whether Kill() has been called. The use of atomic avoids the
// need for a lock.
//
// The issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. Any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartbeats recently.
func (rf *Raft) ticker() {

	for rf.killed() == false {
		a, _ := rand.Int(rand.Reader, big.NewInt(100))
		secs := 400 + a.Int64()

		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep()

		rf.mu.Lock()
		if rf.nodeType == "Leader" {
			rf.mu.Unlock()
			time.Sleep(50 * time.Millisecond)
			continue
		}
		rf.mu.Unlock()
		select {

		case <-time.After(time.Duration(secs) * time.Millisecond):
			rf.mu.Lock()
			rf.nodeType = "Candidate"
			fmt.Printf("Candidate %d started elections \n", rf.me)
			// increment its own term.
			rf.term += 1
			voteCount := 1
			vlock := sync.Mutex{}
			// now start sending request votes to everyone.
			me := rf.me
			// it has voted itself in this term.
			rf.votedFor = me
			lper := len(rf.peers)
			// llen is always atleast 1, should rf.log[llen-1] should be fine
			rf.mu.Unlock()
			for i := 0; i < lper; i++ {
				if i == me {
					continue
				}
				go func(idx int) {
					reply := RequestVoteReply{Decision: false, CurrentTerm: 0}
					rf.mu.Lock()
					term := rf.term
					cid := rf.me
					lastLogIdx := len(rf.log) - 1
					lastLogTerm := rf.log[lastLogIdx].Term

					rf.mu.Unlock()

					args := RequestVoteArgs{
						Term:        term,
						CandidateId: cid,
						LastLogIdx:  lastLogIdx,
						LastLogTerm: lastLogTerm}

					// rn this is synchronous, but we can make it async by using futures.
					resp := rf.sendRequestVote(idx, &args, &reply)

					if !resp {
						return
					}

					rf.mu.Lock()
					defer rf.mu.Unlock()

					if rf.nodeType != "Candidate" || rf.term != args.Term {
						return
					}

					fmt.Printf("VOTEREQUEST sent from: %d to %d, reply: %t  in term: %d \n", me, idx, reply.Decision, rf.term)

					if reply.Decision == true {
						vlock.Lock()
						voteCount += 1
						currentVotes := voteCount
						vlock.Unlock()

						if currentVotes > len(rf.peers)/2 && rf.nodeType == "Candidate" && rf.term == args.Term {
							rf.nodeType = "Leader"
							fmt.Printf("Node %d is now Leader\n", rf.me)
							fmt.Printf("\n")
							fmt.Printf("\n")
							for i := 0; i < len(rf.peers); i++ {
								if i != rf.me {
									// initially initialized to 1.
									rf.nextIndex[i] = len(rf.log)
								}
							}
							// calling the heartbeat handler asynchronously.
							go rf.HBBB()
						}

					} else {
						if reply.CurrentTerm > args.Term {
							rf.term = reply.CurrentTerm
							fmt.Printf("server: %d is now follower \n", rf.me)
							rf.nodeType = "Follower"
							rf.votedFor = -1
							return
						}
						// if the term is valid, then the logs are not
						// upto date. We don't do anything in that case.
					}
				}(i)
			}
		case <-rf.channel:
			// well if the response was received just don't start an election,
			// but you must reset the channel and the timer.
			rf.mu.Lock()
			fmt.Printf("TICKER: HeartBeat in ticker for server %d \n", rf.me)
			rf.mu.Unlock()
		}
	}
}

// The service or tester wants to create a Raft server. The ports
// of all the Raft servers (including this one) are in peers[]. This
// server's port is peers[me]. All the servers' peers[] arrays
// have the same order. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.me = me
	// every server starts out as a follower.
	rf.nodeType = "Follower"
	rf.mu = sync.Mutex{}

	rf.applyc = applyCh
	// send a value on this channel if a heartbeat rpc is received for this rf
	// Your initialization code here (3A, 3B).

	// making this channel bigger.
	rf.channel = make(chan int, 128)
	rf.lastApplied = 0
	rf.log = []LogEntry{}
	// empty entry to make finding prevLogIdx easy.
	rf.log = append(rf.log, LogEntry{Cmd: nil, Term: 0})
	rf.dead = 0
	rf.term = 0
	// has not voted for anyone in term 0 yet.
	rf.votedFor = -1
	// not committed anything.
	rf.commitIndex = 0
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))

	// start ticker goroutine to start elections.
	fmt.Printf("Server %d created, launching gouticker \n", rf.me)
	go rf.ticker()

	// need to figure out how to stop election when candidate receives a higher term rpc.
	return rf
}
