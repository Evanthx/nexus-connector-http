// Package testcaller is for testing only. It holds a workflow that runs in its own namespace and
// makes an HTTP request through the Outbound Connector's Nexus endpoint, the way a real caller would.
package testcaller

import (
	"time"

	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"go.temporal.io/sdk/workflow"
)

const (
	// TaskQueue is the test caller worker's task queue.
	TaskQueue = "http-testcaller"
	// Namespace is the test caller's default namespace.
	Namespace = "http-testcaller"
	// EndpointName is the Nexus endpoint that routes to the Outbound Connector.
	EndpointName = "http-endpoint"
)

// CallerWorkflow sends req through the Outbound Connector and returns the response. timeout is the Nexus
// operation's timeout: the Outbound Connector keeps retrying until shortly before it, then fails with its
// last error. Zero means no timeout, so the Outbound Connector's maximum applies (25 hours by default). A
// failed call is a NexusOperationError; errors.As finds the ApplicationError inside it, which has an
// empty Type: NonRetryable tells a final failure from one retried until the timeout, and its one
// detail is the RequestOutput (StatusCode 0 when no response was received).
func CallerWorkflow(ctx workflow.Context, req httpapi.RequestInput, timeout time.Duration) (httpapi.RequestOutput, error) {
	logger := workflow.GetLogger(ctx)
	c := workflow.NewNexusClient(EndpointName, httpapi.HTTPService.ServiceName)

	var resp httpapi.RequestOutput
	err := c.ExecuteOperation(ctx, httpapi.HTTPService.Request, req, workflow.NexusOperationOptions{
		ScheduleToCloseTimeout: timeout,
	}).Get(ctx, &resp)
	if err != nil {
		logger.Error("HTTP request failed", "url", req.URL, "error", err)
		return httpapi.RequestOutput{}, err
	}
	logger.Info("HTTP response", "url", req.URL, "status", resp.StatusCode, "body", resp.Body)
	return resp, nil
}
