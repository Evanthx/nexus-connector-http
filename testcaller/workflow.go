// Package testcaller is for testing only. It holds workflows that run in their own namespace and
// make HTTP requests through the Outbound Connector's Nexus endpoint, the way a real caller would:
// CallerWorkflow, one request through Nexus directly, and DemoWorkflow, one request each way.
package testcaller

import (
	"io"
	"time"

	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"github.com/temporalio/nexus-connector-http/httpconnector/httpcaller"
	"github.com/temporalio/nexus-connector-http/httpconnector/httpclient"
	"go.temporal.io/sdk/workflow"
)

const (
	// TaskQueue is the test caller worker's task queue.
	TaskQueue = "http-testcaller"
	// Namespace is the test caller's default namespace.
	Namespace = "http-testcaller"
	// EndpointName is the Nexus endpoint that routes to the Outbound Connector. The worker's calling
	// plugin holds it (httpcaller.Plugin(EndpointName)).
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

// DemoResult is what DemoWorkflow got from each of its three calls: the status and body.
type DemoResult struct {
	Plugin, DropIn, Direct string
}

// DemoWorkflow GETs url three times, once each way a Go workflow can call the Outbound Connector:
//
//   - with the calling plugin's typed helper, httpcaller.Request;
//   - with the drop-in http.Client, httpclient.ForWorkflow, as code written for net/http would;
//   - with a Nexus client of its own, naming the endpoint, as CallerWorkflow does and as workflows
//     in other languages do.
//
// Each request has a query parameter, via, saying which way it was made. The first two need the
// worker to have the calling plugin (httpcaller.Plugin(EndpointName)).
func DemoWorkflow(ctx workflow.Context, url string) (DemoResult, error) {
	var result DemoResult

	// 1. The calling plugin: the worker holds the endpoint.
	resp, err := httpcaller.Request(ctx, httpapi.RequestInput{URL: url, QueryParams: via("plugin")},
		workflow.NexusOperationOptions{})
	if err != nil {
		return result, err
	}
	result.Plugin = resp.Status + ": " + resp.Body

	// 2. The drop-in http.Client: no timeout and no context deadline, which aren't replay-safe.
	hc := httpclient.ForWorkflow(ctx)
	r, err := hc.Get(url + "?via=drop-in")
	if err != nil {
		return result, err
	}
	body, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		return result, err
	}
	result.DropIn = r.Status + ": " + string(body)

	// 3. Nexus directly: the workflow names the endpoint itself.
	c := workflow.NewNexusClient(EndpointName, httpapi.HTTPService.ServiceName)
	err = c.ExecuteOperation(ctx, httpapi.HTTPService.Request, httpapi.RequestInput{URL: url, QueryParams: via("direct")},
		workflow.NexusOperationOptions{}).Get(ctx, &resp)
	if err != nil {
		return result, err
	}
	result.Direct = resp.Status + ": " + resp.Body
	return result, nil
}

func via(how string) *httpapi.RequestInputQueryParams {
	return &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"via": how}}
}
