package controller

import (
	"testing"

	"minikafka/transport"
)

// The controller works the same over the simulated network, and error
// codes survive the trip.
func TestServiceOverSimNet(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	net := transport.NewSimNet(1)
	if err := net.Serve("controller", ServiceName, NewService(c)); err != nil {
		t.Fatal(err)
	}
	client := net.Caller("b1")

	var created CreateTopicReply
	req := &CreateTopicRequest{Name: "t", Partitions: 2, ReplicationFactor: 3}
	if err := client.Call("controller", "Controller.CreateTopic", req, &created); err != nil {
		t.Fatal(err)
	}
	if created.Err != OK || len(created.Resp.Partitions) != 2 {
		t.Fatalf("CreateTopic reply %+v", created)
	}

	var again CreateTopicReply
	if err := client.Call("controller", "Controller.CreateTopic", req, &again); err != nil {
		t.Fatal(err)
	}
	if again.Err != ErrTopicExists {
		t.Fatalf("duplicate topic: %v", again.Err)
	}

	var hb HeartbeatReply
	if err := client.Call("controller", "Controller.Heartbeat", &HeartbeatRequest{BrokerID: 1}, &hb); err != nil {
		t.Fatal(err)
	}
	if hb.Err != OK || len(hb.Resp.Partitions) != 2 {
		t.Fatalf("Heartbeat reply %+v", hb)
	}

	p := created.Resp.Partitions[0]
	var alt AlterISRReply
	if err := client.Call("controller", "Controller.AlterISR", &AlterISRRequest{
		Topic: "t", Partition: 0, LeaderID: p.Leader, LeaderEpoch: p.LeaderEpoch,
		PartitionEpoch: p.PartitionEpoch, NewISR: []BrokerID{p.Leader},
	}, &alt); err != nil {
		t.Fatal(err)
	}
	if alt.Err != OK || len(alt.State.ISR) != 1 {
		t.Fatalf("AlterISR reply %+v", alt)
	}

	var md MetadataReply
	if err := client.Call("controller", "Controller.Metadata", &MetadataRequest{Topics: []string{"nope"}}, &md); err != nil {
		t.Fatal(err)
	}
	if md.Err != ErrUnknownTopic {
		t.Fatalf("unknown topic: %v", md.Err)
	}
}
