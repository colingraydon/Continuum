package paxos

import "testing"

// recordingObserver counts votes by phase and result.
type recordingObserver struct {
	votes map[string]int
}

func (o *recordingObserver) PaxosVote(phase string, granted bool) {
	if o.votes == nil {
		o.votes = map[string]int{}
	}
	result := "rejected"
	if granted {
		result = "granted"
	}
	o.votes[phase+"/"+result]++
}

func TestObserver_ReportsVotes(t *testing.T) {
	a := NewAcceptor()
	obs := &recordingObserver{}
	a.SetObserver(obs)
	low, high := Ballot{Counter: 1, Node: "a"}, Ballot{Counter: 2, Node: "b"}

	mustPrepare(t, a, high)                            // granted
	mustPrepare(t, a, low)                             // rejected: high was promised
	mustAccept(t, a, Mutation{Key: "k", Ballot: low})  // rejected
	mustAccept(t, a, Mutation{Key: "k", Ballot: high}) // granted

	want := map[string]int{
		"prepare/granted": 1, "prepare/rejected": 1,
		"accept/granted": 1, "accept/rejected": 1,
	}
	for k, n := range want {
		if obs.votes[k] != n {
			t.Errorf("votes = %v, want %v", obs.votes, want)
			break
		}
	}
}

func mustPrepare(t *testing.T, a *Acceptor, b Ballot) {
	t.Helper()
	if _, err := a.Prepare("k", b); err != nil {
		t.Fatal(err)
	}
}

func mustAccept(t *testing.T, a *Acceptor, m Mutation) {
	t.Helper()
	if _, err := a.Accept(m); err != nil {
		t.Fatal(err)
	}
}

func TestSetObserver_NilRestoresNop(t *testing.T) {
	a := NewAcceptor()
	a.SetObserver(nil)
	mustPrepare(t, a, Ballot{Counter: 1, Node: "a"}) // must not panic
}
