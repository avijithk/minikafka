package broker

// Service exposes a Broker over transport (net/rpc) as "Broker.Produce",
// "Broker.Fetch", "Broker.EpochEnd" and the consumer-group calls
// ("Broker.JoinGroup", ...). Errors travel in the reply's Err field.
type Service struct {
	b *Broker
}

// NewService wraps b for serving under ServiceName.
func NewService(b *Broker) *Service { return &Service{b: b} }

func (s *Service) Produce(req *ProduceRequest, reply *ProduceReply) error {
	*reply = s.b.Produce(*req)
	return nil
}

func (s *Service) Fetch(req *FetchRequest, reply *FetchReply) error {
	*reply = s.b.Fetch(*req)
	return nil
}

func (s *Service) EpochEnd(req *EpochEndRequest, reply *EpochEndReply) error {
	*reply = s.b.EpochEnd(*req)
	return nil
}

func (s *Service) JoinGroup(req *JoinGroupRequest, reply *JoinGroupReply) error {
	*reply = s.b.coord.JoinGroup(*req)
	return nil
}

func (s *Service) SyncGroup(req *SyncGroupRequest, reply *SyncGroupReply) error {
	*reply = s.b.coord.SyncGroup(*req)
	return nil
}

func (s *Service) GroupHeartbeat(req *GroupHeartbeatRequest, reply *GroupHeartbeatReply) error {
	*reply = s.b.coord.Heartbeat(*req)
	return nil
}

func (s *Service) CommitOffsets(req *CommitOffsetsRequest, reply *CommitOffsetsReply) error {
	*reply = s.b.coord.CommitOffsets(*req)
	return nil
}

func (s *Service) FetchOffsets(req *FetchOffsetsRequest, reply *FetchOffsetsReply) error {
	*reply = s.b.coord.FetchOffsets(*req)
	return nil
}

func (s *Service) LeaveGroup(req *LeaveGroupRequest, reply *LeaveGroupReply) error {
	*reply = s.b.coord.LeaveGroup(*req)
	return nil
}
