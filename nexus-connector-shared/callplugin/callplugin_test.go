package callplugin

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func endpointActivity(ctx context.Context) (string, error) {
	return ActivityEndpoint(ctx, "TestService")
}

// endpointsWorkflow returns the endpoint for TestService as the workflow and an activity see it.
func endpointsWorkflow(ctx workflow.Context) ([]string, error) {
	inWorkflow, err := Endpoint(ctx, "TestService")
	if err != nil {
		return nil, err
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10e9})
	var inActivity string
	if err := workflow.ExecuteActivity(ctx, endpointActivity).Get(ctx, &inActivity); err != nil {
		return nil, err
	}
	return []string{inWorkflow, inActivity}, nil
}

// The plugin's interceptor gives workflows and activities the endpoint for its service.
func TestEndpoint_FromWorkflowAndActivity(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{
		&workerInterceptor{key: key{"TestService"}, endpoint: "test-endpoint"},
	}})
	env.RegisterActivityWithOptions(endpointActivity, activity.RegisterOptions{Name: "endpointActivity"})
	env.ExecuteWorkflow(endpointsWorkflow)
	require.NoError(t, env.GetWorkflowError())
	var got []string
	require.NoError(t, env.GetWorkflowResult(&got))
	require.Equal(t, []string{"test-endpoint", "test-endpoint"}, got)
}

// Without the plugin, or with one for another service, Endpoint says to add the plugin.
func TestEndpoint_MissingPlugin(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{
		&workerInterceptor{key: key{"OtherService"}, endpoint: "other-endpoint"},
	}})
	env.ExecuteWorkflow(endpointsWorkflow)
	require.ErrorContains(t, env.GetWorkflowError(), "no Nexus endpoint for TestService: add the connector's calling plugin")

	_, err := ActivityEndpoint(context.Background(), "TestService")
	require.ErrorContains(t, err, "no Nexus endpoint for TestService")
}

func TestNew_RequiresServiceAndEndpoint(t *testing.T) {
	_, err := New("", "e")
	require.Error(t, err)
	_, err = New("S", "")
	require.Error(t, err)
	p, err := New("S", "e")
	require.NoError(t, err)
	require.Equal(t, "nexus-connector-caller-S", p.Name())
}
