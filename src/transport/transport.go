// Package transport is how MiniKafka nodes (controller, brokers, clients) call each other.
package transport

import "errors"

// ErrUnreachable is returned when a call could not be completed because of the network: the node is down, the link is cut, the request or reply was lost, or the call timed out.
var ErrUnreachable = errors.New("transport: node unreachable")

// Caller sends RPCs.
type Caller interface {
	Call(to, method string, args, reply any) error
}
