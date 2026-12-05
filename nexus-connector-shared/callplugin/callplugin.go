// Package callplugin is the calling plugin: a Temporal worker plugin for the workers that call a
// connector, not the one that serves it. It holds the Nexus endpoint that reaches the connector's
// service, so workflows and activities on the worker call it without naming the endpoint each
// time. It doesn't run the connector, read its settings, or check anything: that happens where
// the service is hosted.
//
// Each connector wraps it in a typed package (such as httpcaller):
//
//	w := worker.New(c, "my-queue", worker.Options{
//		Plugins: []worker.Plugin{httpcaller.Plugin("http-endpoint")},
//	})
//
// Add it to worker.Options.Plugins, not client.Options.Plugins: on the client it would apply to
// every worker made from that client.
package callplugin

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// New returns the plugin that gives the worker's workflows and activities endpoint as the Nexus
// endpoint for service, such as "HTTPService". Endpoint and ActivityEndpoint read it back. A
// worker may have one plugin per service.
func New(service, endpoint string) (*temporal.SimplePlugin, error) {
	if service == "" || endpoint == "" {
		return nil, fmt.Errorf("callplugin: the service and the endpoint are both required, got %q and %q", service, endpoint)
	}
	return temporal.NewSimplePlugin(temporal.SimplePluginOptions{
		Name:               "nexus-connector-caller-" + service,
		WorkerInterceptors: []interceptor.WorkerInterceptor{&workerInterceptor{key: key{service}, endpoint: endpoint}},
	})
}

// Endpoint is the Nexus endpoint for service that the worker's calling plugin holds, for workflow
// code. It is an error if the worker running the workflow has no plugin for service.
func Endpoint(ctx workflow.Context, service string) (string, error) {
	if e, ok := ctx.Value(key{service}).(string); ok {
		return e, nil
	}
	return "", missing(service)
}

// ActivityEndpoint is Endpoint for an activity: the endpoint the calling plugin on the worker
// running the activity holds.
func ActivityEndpoint(ctx context.Context, service string) (string, error) {
	if e, ok := ctx.Value(key{service}).(string); ok {
		return e, nil
	}
	return "", missing(service)
}

func missing(service string) error {
	return fmt.Errorf("no Nexus endpoint for %s: add the connector's calling plugin to this worker's options (worker.Options.Plugins)", service)
}

// key is the context key for a service's endpoint.
type key struct{ service string }

// workerInterceptor puts the endpoint into the context of every workflow, update handler and
// activity the worker runs.
type workerInterceptor struct {
	interceptor.WorkerInterceptorBase
	key      key
	endpoint string
}

func (w *workerInterceptor) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &workflowInbound{WorkflowInboundInterceptorBase: interceptor.WorkflowInboundInterceptorBase{Next: next}, w: w}
}

func (w *workerInterceptor) InterceptActivity(_ context.Context, next interceptor.ActivityInboundInterceptor) interceptor.ActivityInboundInterceptor {
	return &activityInbound{ActivityInboundInterceptorBase: interceptor.ActivityInboundInterceptorBase{Next: next}, w: w}
}

type workflowInbound struct {
	interceptor.WorkflowInboundInterceptorBase
	w *workerInterceptor
}

func (i *workflowInbound) ExecuteWorkflow(ctx workflow.Context, in *interceptor.ExecuteWorkflowInput) (any, error) {
	return i.Next.ExecuteWorkflow(workflow.WithValue(ctx, i.w.key, i.w.endpoint), in)
}

func (i *workflowInbound) ExecuteUpdate(ctx workflow.Context, in *interceptor.UpdateInput) (any, error) {
	return i.Next.ExecuteUpdate(workflow.WithValue(ctx, i.w.key, i.w.endpoint), in)
}

type activityInbound struct {
	interceptor.ActivityInboundInterceptorBase
	w *workerInterceptor
}

func (i *activityInbound) ExecuteActivity(ctx context.Context, in *interceptor.ExecuteActivityInput) (any, error) {
	return i.Next.ExecuteActivity(context.WithValue(ctx, i.w.key, i.w.endpoint), in)
}
