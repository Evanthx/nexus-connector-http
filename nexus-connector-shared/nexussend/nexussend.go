// Package nexussend sends an Inbound Connector's messages to a Nexus endpoint, one standalone Nexus
// operation per message. It knows nothing about the system the messages come from, so every
// Inbound Connector can use it: the connector reads each message, names its operation, and sends
// it through a Sender.
//
// A Sender is built in layers, each a Sender wrapping the next:
//
//	sender := nexussend.NewRetrying(nexus, backoff, logger)
//
// Nexus starts the operation. Retrying retries it until it starts. A new layer for shared sending
// behaviour (metrics, logging) is another Sender wrapping these.
package nexussend

import (
	"context"
	"errors"
)

// Sender sends one operation. It returns nil once the operation has started (or had already
// started), an error wrapping ErrTooLarge if the server refused its input as too large, and
// otherwise an error the caller may retry (or ctx's error).
type Sender interface {
	Send(ctx context.Context, op Operation) error
}

// Operation is one message to send.
type Operation struct {
	// ID is the operation ID. Sending the same ID again never starts the operation again, even if
	// it failed, so a message delivered again after a crash isn't processed twice.
	ID string
	// Input is the operation's input: the message.
	Input any
	// Summary is shown with the operation in the Temporal UI and CLI, such as where the messages
	// came from.
	Summary string
}

// ErrTooLarge means the server refused the operation's input as larger than it allows. No retry
// can deliver it: send the message to the dead-letter destination.
var ErrTooLarge = errors.New("the server refused the operation's input as too large")

// SenderFunc is a function used as a Sender.
type SenderFunc func(ctx context.Context, op Operation) error

// Send calls f.
func (f SenderFunc) Send(ctx context.Context, op Operation) error { return f(ctx, op) }
