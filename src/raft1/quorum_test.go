package raft

import (
	"sync"
	"testing"
)

// Compare the leader's order statistic against an independent count of
// acknowledgments. Log entries 1 and 2 belong to the current term.
func TestCommitQuorum(t *testing.T) {
	for _, tt := range []struct {
		name  string
		match []int
		want  int
	}{
		{"half of four", []int{2, 0, 2, 0}, 0},
		{"three of four", []int{2, 0, 2, 2}, 2},
		{"different frontiers", []int{2, 1, 0, 2}, 1},
		{"two of three", []int{2, 0, 2}, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := commitAt(tt.match, 3); got != tt.want {
				t.Fatalf("matchIndex=%v: committed %d, want %d", tt.match, got, tt.want)
			}
		})
	}
}

func commitAt(match []int, term int) int {
	rf := &Raft{
		state: Leader, currentTerm: term, matchIndex: match,
		log: []LogEntry{{}, {Term: 3}, {Term: 3}},
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.advanceCommitIndex()
	return rf.commitIndex
}

func TestCommitFrontiers(t *testing.T) {
	// The leader has both entries. Enumerate all follower prefixes of length 0, 1 or 2.
	for n := 2; n <= 8; n++ {
		match := make([]int, n)
		match[0] = 2
		var visit func(int)
		visit = func(peer int) {
			if peer < n {
				for i := 0; i <= 2; i++ {
					match[peer] = i
					visit(peer + 1)
				}
				return
			}
			want := 0
			for index := 1; index <= 2; index++ {
				acks := 0
				for _, last := range match {
					if last >= index {
						acks++
					}
				}
				if 2*acks > n {
					want = index
				}
			}
			if got := commitAt(match, 3); got != want {
				t.Fatalf("matchIndex=%v: committed %d, want %d", match, got, want)
			}
			if got := commitAt(match, 4); got != 0 {
				t.Fatalf("committed previous-term entry %d directly for %v", got, match)
			}
		}
		visit(1)
	}
}
