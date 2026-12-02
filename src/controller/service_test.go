package controller

import (
	"testing"

	"minikafka/transport"
)

// The controller works the same over the simulated network, and error
// codes survive the trip.
func TestServiceOverSimNet(t *testing.T) {
	e := newEnv(t)
	net := transport.NewSimNet(1)
	if err := net.Serve("controller", ServiceName, NewService(e.Controller)); err != nil {
		t.Fatal(err)
	}
	call := func(method string, req, reply any) {
		t.Helper()
		if err := net.Caller("b1").Call("controller", "Controller."+method, req, reply); err != nil {
			t.Fatalf("%s: %v", method, err)
		}
	}

	var created, again CreateTopicReply
	req := &CreateTopicRequest{Name: "t", Partitions: 2, ReplicationFactor: 3}
	if call("CreateTopic", req, &created); created.Err != OK || len(created.Resp.Partitions) != 2 {
		t.Fatalf("CreateTopic reply %+v", created)
	}
	if call("CreateTopic", req, &again); again.Err != ErrTopicExists {
		t.Fatalf("duplicate topic: %v", again.Err)
	}
	var hb HeartbeatReply
	if call("Heartbeat", &HeartbeatRequest{BrokerID: 1}, &hb); hb.Err != OK || len(hb.Resp.Partitions) != 2 {
		t.Fatalf("Heartbeat reply %+v", hb)
	}
	p := created.Resp.Partitions[0]
	ar := alterReq(p, p.Leader)
	var alt AlterISRReply
	if call("AlterISR", &ar, &alt); alt.Err != OK || len(alt.State.ISR) != 1 {
		t.Fatalf("AlterISR reply %+v", alt)
	}
	var md MetadataReply
	if call("Metadata", &MetadataRequest{Topics: []string{"nope"}}, &md); md.Err != ErrUnknownTopic {
		t.Fatalf("unknown topic: %v", md.Err)
	}
	var a, b AllocateProducerIDReply
	call("AllocateProducerID", &AllocateProducerIDRequest{}, &a)
	call("AllocateProducerID", &AllocateProducerIDRequest{}, &b)
	if a.Err != OK || b.Err != OK || a.ProducerID < 0 || a.ProducerID == b.ProducerID {
		t.Fatalf("producer IDs: %+v %+v", a, b)
	}
}
