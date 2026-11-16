// Package transport is how MiniKafka nodes (controller, brokers, clients)
// call each other.
//
// Everything is built on the standard library's net/rpc, so a service is a
// plain struct whose exported methods look like
//
//	func (s *T) Method(args *Args, reply *Reply) error
//
// and a call names the method as "ServiceName.Method". A service type
// should have no other exported methods, or net/rpc logs warnings.
//
// There are two implementations of Caller:
//
//   - SimNet runs every node in one process and can drop, delay, duplicate
//     and cut messages. All fault-injection tests use it.
//   - TCPCaller and ListenTCP talk over real TCP, for running brokers as
//     separate processes (benchmarks, demo, kill -9).
//
// Errors: a network problem always comes back as ErrUnreachable, which
// means "the call may or may not have run on the other side". Callers
// retry these. Application errors should be sent as a field in the reply
// (for example an ErrCode), not returned from the method, because net/rpc
// flattens returned errors into strings.
package transport

import "errors"

// ErrUnreachable is returned when a call could not be completed because of
// the network: the node is down, the link is cut, the request or reply was
// lost, or the call timed out. The call may still have run on the server.
var ErrUnreachable = errors.New("transport: node unreachable")

// Caller sends RPCs. to is the address (TCP) or name (SimNet) of the node
// to call, method is "Service.Method", and reply must be a pointer to a
// fresh, zero-valued reply struct.
type Caller interface {
	Call(to, method string, args, reply any) error
}
