package controller

// ServiceName is the name the controller is served under. Calls look like
// "Controller.Heartbeat".
const ServiceName = "Controller"

// Service exposes a Controller over transport (net/rpc). Every reply has an
// Err field instead of returning a Go error, because net/rpc would turn the
// ErrCode into a plain string.
type Service struct {
	c *Controller
}

// NewService wraps c for serving.
func NewService(c *Controller) *Service { return &Service{c: c} }

type CreateTopicReply struct {
	Resp CreateTopicResponse
	Err  ErrCode
}

type MetadataReply struct {
	Resp MetadataResponse
	Err  ErrCode
}

type HeartbeatReply struct {
	Resp HeartbeatResponse
	Err  ErrCode
}

type AlterISRReply struct {
	State PartitionState
	Err   ErrCode
}

func (s *Service) CreateTopic(req *CreateTopicRequest, reply *CreateTopicReply) error {
	resp, err := s.c.CreateTopic(*req)
	reply.Resp, reply.Err = resp, toCode(err)
	return nil
}

func (s *Service) Metadata(req *MetadataRequest, reply *MetadataReply) error {
	resp, err := s.c.Metadata(*req)
	reply.Resp, reply.Err = resp, toCode(err)
	return nil
}

func (s *Service) Heartbeat(req *HeartbeatRequest, reply *HeartbeatReply) error {
	resp, err := s.c.Heartbeat(*req)
	reply.Resp, reply.Err = resp, toCode(err)
	return nil
}

func (s *Service) AlterISR(req *AlterISRRequest, reply *AlterISRReply) error {
	state, err := s.c.AlterISR(*req)
	reply.State, reply.Err = state, toCode(err)
	return nil
}

type AllocateProducerIDReply struct {
	ProducerID int64
	Err        ErrCode
}

func (s *Service) AllocateProducerID(req *AllocateProducerIDRequest, reply *AllocateProducerIDReply) error {
	id, err := s.c.AllocateProducerID()
	reply.ProducerID, reply.Err = id, toCode(err)
	return nil
}

// toCode turns an error from the Controller into an ErrCode. Every error
// the Controller returns is already an ErrCode.
func toCode(err error) ErrCode {
	if err == nil {
		return OK
	}
	if code, ok := err.(ErrCode); ok {
		return code
	}
	return ErrStorage
}
