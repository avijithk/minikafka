package broker

// Service exposes a Broker over transport (net/rpc) as "Broker.Produce"
// and "Broker.Fetch". Errors travel in the reply's Err field.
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
