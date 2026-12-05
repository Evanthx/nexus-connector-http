package nexussend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

// Nexus starts each operation as a standalone Nexus operation on an endpoint. Send returns once
// the operation has started, so the next can start while it runs.
//
// An operation ID is delivered at most once: a start with an ID already used never runs the
// operation again, even if it failed. A failed operation was delivered, and is handled in
// Temporal, where its receiver's workflow can be fixed and reset.
type Nexus struct {
	nexus     client.NexusClient
	operation string
	timeout   time.Duration
}

// NewNexus returns a Nexus that starts operation of service through endpoint, each allowed timeout
// to complete.
func NewNexus(c client.Client, endpoint, service, operation string, timeout time.Duration) (*Nexus, error) {
	nc, err := c.NewNexusClient(client.NexusClientOptions{Endpoint: endpoint, Service: service})
	if err != nil {
		return nil, err
	}
	return &Nexus{nexus: nc, operation: operation, timeout: timeout}, nil
}

// Send starts the operation. With these policies, a start with an ID already used starts nothing
// new: if its operation is running, the start attaches to it; if it has closed, whether it
// succeeded or failed, the server reports it already started, which counts as sent.
func (n *Nexus) Send(ctx context.Context, op Operation) error {
	_, err := n.nexus.ExecuteOperation(ctx, n.operation, op.Input, client.StartNexusOperationOptions{
		ID:                     op.ID,
		ScheduleToCloseTimeout: n.timeout,
		IDConflictPolicy:       enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
		IDReusePolicy:          enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Summary:                op.Summary,
	})
	var started *serviceerror.NexusOperationExecutionAlreadyStarted
	switch {
	case errors.As(err, &started):
		return nil // delivered before
	case refusedAsTooLarge(err):
		return fmt.Errorf("%w: %w", ErrTooLarge, err)
	}
	return err
}

// refusedAsTooLarge reports whether an operation was refused because its input is too large: the
// one refusal that is about the messages, not the setup. That is the server's InvalidArgument
// ("exceeds size limit"), or gRPC's own limit on a request's size, which comes first for a large
// enough input: ResourceExhausted with no cause, saying "message larger than max". Other refusals,
// including throttling and quotas (ResourceExhausted with a cause) and other InvalidArguments such
// as an operation timeout the namespace doesn't allow, would refuse every message alike, so they
// are retried, and the Inbound Connector waits for the setup to be fixed rather than sending every
// message to the dead-letter destination.
func refusedAsTooLarge(err error) bool {
	var invalid *serviceerror.InvalidArgument
	if errors.As(err, &invalid) && strings.Contains(invalid.Error(), "exceeds size limit") {
		return true
	}
	var exhausted *serviceerror.ResourceExhausted
	return errors.As(err, &exhausted) && exhausted.Cause == enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED &&
		strings.Contains(exhausted.Error(), "message larger than max")
}
