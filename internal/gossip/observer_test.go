package gossip

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

// recordingObserver counts every gossip event. Transport events arrive on
// the receive goroutine, so it locks.
type recordingObserver struct {
	mu                                  sync.Mutex
	sent, received                      int
	dropped                             map[string]int
	suspected, suspectDead, refutations int
}

func (o *recordingObserver) inc(f *int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	*f++
}

func (o *recordingObserver) DatagramSent()        { o.inc(&o.sent) }
func (o *recordingObserver) DatagramReceived()    { o.inc(&o.received) }
func (o *recordingObserver) MemberSuspected()     { o.inc(&o.suspected) }
func (o *recordingObserver) SuspectDeclaredDead() { o.inc(&o.suspectDead) }
func (o *recordingObserver) Refuted()             { o.inc(&o.refutations) }

func (o *recordingObserver) DatagramDropped(reason string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.dropped == nil {
		o.dropped = map[string]int{}
	}
	o.dropped[reason]++
}

func (o *recordingObserver) counts() (sent, received int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.sent, o.received
}

func TestTransport_ReportsSentAndReceived(t *testing.T) {
	sender, receiver := newTestTransport(t), newTestTransport(t)
	sendObs, recvObs := &recordingObserver{}, &recordingObserver{}
	sender.SetObserver(sendObs)
	receiver.SetObserver(recvObs)
	receiver.Start()

	members := bigMemberList(60) // several datagrams
	addr := fmt.Sprintf("127.0.0.1:%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)
	if err := sender.Send(addr, &GossipMessage{Type: MessagePushPull, From: members[0].ID, Members: members}); err != nil {
		t.Fatal(err)
	}
	drainMembers(t, receiver, map[string]bool{}, 300*time.Millisecond, time.After(5*time.Second))

	sent, _ := sendObs.counts()
	_, received := recvObs.counts()
	if sent < 2 || received != sent {
		t.Errorf("sent=%d received=%d, want several datagrams, all received", sent, received)
	}
}

func TestTransport_DeliverReportsDropReasons(t *testing.T) {
	valid := []byte(`{"type":0,"from":"a","members":[]}`)
	signed := &authenticator{keys: [][]byte{keyA}}
	tests := []struct {
		name  string
		auth  *authenticator
		queue int
		data  []byte
		full  bool
		want  string
	}{
		{"queued", nil, 1, valid, false, ""},
		{"too large", nil, 1, valid, true, DropTooLarge},
		{"parse error", nil, 1, []byte("not json"), false, DropParse},
		{"bad tag", signed, 1, valid, false, DropAuth},
		{"good tag", signed, 1, signed.seal(valid), false, ""},
		{"queue full", nil, 0, valid, false, DropQueueFull},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tr := &Transport{auth: tc.auth, incoming: make(chan *GossipMessage, tc.queue), obs: nopObserver{}}
			if got := tr.deliver(tc.data, tc.full); got != tc.want {
				t.Errorf("deliver = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestMemberList_ReportsTransitionsAndRefutation(t *testing.T) {
	ml := NewMemberList("self", "127.0.0.1:1", nil)
	obs := &recordingObserver{}
	ml.SetObserver(obs)
	ml.Add("a", "127.0.0.1:2")
	ml.Add("b", "127.0.0.1:3")

	ml.MarkSuspect("a")
	ml.MarkDead("a") // suspect -> dead
	ml.MarkDead("b") // alive -> dead (an operator removal), not counted
	ml.Merge([]*Member{{ID: "self", Status: MemberSuspect}})

	if obs.suspected != 1 || obs.suspectDead != 1 || obs.refutations != 1 {
		t.Errorf("suspected=%d suspectDead=%d refutations=%d, want 1 each",
			obs.suspected, obs.suspectDead, obs.refutations)
	}
}

func TestSetObserver_NilRestoresNop(t *testing.T) {
	ml := NewMemberList("self", "127.0.0.1:1", nil)
	ml.SetObserver(nil)
	ml.Add("a", "127.0.0.1:2")
	ml.MarkSuspect("a") // must not panic
	newTestTransport(t).SetObserver(nil)
}
