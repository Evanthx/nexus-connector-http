// Package httpcaller is the HTTP connector's calling plugin, for the workers that call the
// connector: it holds the Nexus endpoint that reaches HTTPService, so workflows call it in one line
// without naming the endpoint.
//
//	w := worker.New(c, "my-queue", worker.Options{
//		Plugins: []worker.Plugin{httpcaller.Plugin("http-endpoint")},
//	})
//
//	// in a workflow on that worker:
//	resp, err := httpcaller.Request(ctx, httpapi.RequestInput{URL: "https://api.example.com/items"},
//		workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Hour})
//
// The drop-in http.Client (package httpclient) reads the same endpoint, in workflows and
// activities. The plugin doesn't touch the worker's data converter or codec: to encrypt, give the
// caller's client the same codec as the Outbound Connector (docs/encryption.md).
//
// Add it to worker.Options.Plugins, not client.Options.Plugins: on the client it would apply to
// every worker made from that client.
package httpcaller

import (
	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/callplugin"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Plugin is the calling plugin for the HTTP connector's Nexus endpoint, endpoint, for
// worker.Options.Plugins. It panics if endpoint is empty, the one way it can fail, as
// workflow.NewNexusClient does for a missing endpoint: that is a mistake in the program, found as
// soon as it starts.
func Plugin(endpoint string) worker.Plugin {
	p, err := callplugin.New(httpapi.HTTPService.ServiceName, endpoint)
	if err != nil {
		panic(err) //nolint:forbidigo // Must-style, as workflow.NewNexusClient: an empty endpoint is a bug in the program, found at startup
	}
	return p
}

// Endpoint is the Nexus endpoint the worker's Plugin holds, for workflow code that calls the
// connector some other way. It is an error if the worker has no Plugin.
func Endpoint(ctx workflow.Context) (string, error) {
	return callplugin.Endpoint(ctx, httpapi.HTTPService.ServiceName)
}

// Request sends in through the HTTP connector and returns the response, from workflow code on a
// worker with Plugin. opts are the Nexus operation's options: its ScheduleToCloseTimeout is how
// long the connector keeps retrying (until 10 seconds before it); zero means the connector's
// maximum (25 hours by default).
//
// A failed call returns the NexusOperationError; errors.As finds the ApplicationError inside it,
// whose NonRetryable tells a final failure from one retried until the timeout and whose one detail
// is the RequestOutput (StatusCode 0 when no response was received). See docs/errors.md.
func Request(ctx workflow.Context, in httpapi.RequestInput, opts workflow.NexusOperationOptions) (httpapi.RequestOutput, error) {
	endpoint, err := Endpoint(ctx)
	if err != nil {
		return httpapi.RequestOutput{}, err
	}
	var out httpapi.RequestOutput
	err = workflow.NewNexusClient(endpoint, httpapi.HTTPService.ServiceName).
		ExecuteOperation(ctx, httpapi.HTTPService.Request, in, opts).Get(ctx, &out)
	return out, err
}
