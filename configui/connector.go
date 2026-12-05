package main

// This file is what the setup page knows about this repo's program, the Outbound Connector, and the checks
// particular to it. The variables themselves come from nexushost.Program(httpconnector.Connector{}).
// The rest of the page
// is the configui package in nexus-connector-shared.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"github.com/temporalio/nexus-connector-http/httpconnector"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/configui"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/nexushost"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/temporalclient"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

const pageTitle = "HTTP connector setup"

// outbound is every variable the Outbound Connector reads.
var outbound = nexushost.Program(httpconnector.Connector{})

var programs = []configui.Program{{
	Settings:      outbound,
	ClientOptions: temporalclient.Options,
	TaskQueue: func(env settings.Env) string {
		q, _ := nexushost.TaskQueue.Get(env) // "" when unset: the Settings check reports it
		return q
	},
	EndpointName:            "http-endpoint",
	EndpointDescriptionFile: "./endpoint-description.md",
	TestFields: []configui.TestField{
		{
			ID: "url", Kind: "text", Label: "Test request URL", Placeholder: "https://httpbin.org/get",
			Help: "Optional. The Test sends one GET to this URL through the Outbound Connector's own request code, with the " +
				"settings above, and shows the status or the error. The host must be allowed.",
		},
		{
			ID: "secret", Kind: "instance", Family: httpconnector.SecretEnvPrefix, Label: "Send a secret",
			Help: "Optional. Send this secret with the test request as a Bearer token, as a request whose " +
				"`Authorization` header is the secret's name would. The URL's host must be in its allowed domains.",
		},
	},
	Check: checkOutbound,
}}

// checkOutbound builds the Outbound Connector from env as it builds itself at startup, then reports what it allows,
// any secret domain the allowlist doesn't allow, and, if fields has a url, the result of one GET
// sent through the Outbound Connector's Request activity.
func checkOutbound(_ context.Context, env settings.Env, fields map[string]string) configui.Check {
	c := configui.Check{Title: "Outbound Connector"}
	vals, err := outbound.Load(env)
	if err != nil {
		c.Skipped = "Fix the settings first."
		return c
	}
	a := httpconnector.New(httpconnector.ConfigFrom(vals), env)
	c.Passed = a.Describe()
	if err := a.CheckSecretsAllowed(); err != nil {
		c.Problems = strings.Split(err.Error(), "\n")
	}
	url := strings.TrimSpace(fields["url"])
	if url == "" {
		return c
	}
	req := httpapi.RequestInput{URL: url}
	label := "GET " + url
	if name := fields["secret"]; name != "" {
		envVar := httpconnector.SecretEnvPrefix + name
		req.Headers = &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"Authorization": envVar}}
		label += " with " + envVar
	}
	out, err := sendTest(a, req)
	if err != nil {
		c.Problems = append(c.Problems, label+": "+describeError(err))
		return c
	}
	c.Passed = append(c.Passed, fmt.Sprintf("%s: %s in %d ms; %s", label, out.Status, out.DurationMillis, summary(out)))
	return c
}

// sendTest runs a's Request activity once for req, outside any worker, in the SDK's test
// activity environment: the activity needs an activity context, and only a worker or the test
// environment makes one. The request goes out for real.
func sendTest(a *httpconnector.HTTPActivities, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
	var suite testsuite.WorkflowTestSuite
	suite.SetLogger(log.NewStructuredLogger(slog.New(slog.DiscardHandler)))
	env := suite.NewTestActivityEnvironment()
	env.RegisterActivity(a.Request)
	val, err := env.ExecuteActivity(a.Request, req)
	if err != nil {
		return httpapi.RequestOutput{}, err
	}
	var out httpapi.RequestOutput
	err = val.Get(&out)
	return out, err
}

// describeError is the Outbound Connector's error message, with the response's status if it has
// one.
func describeError(err error) string {
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) {
		return err.Error()
	}
	msg := ae.Message()
	var out httpapi.RequestOutput
	if ae.HasDetails() && ae.Details(&out) == nil && out.Status != "" {
		msg += " (" + out.Status + "; " + summary(out) + ")"
	}
	return msg
}

// summary is a response's headers in brief: its Content-Type, how many headers, and the body's
// size. The body and other header values aren't shown.
func summary(out httpapi.RequestOutput) string {
	h := http.Header(out.Headers.AdditionalProperties)
	parts := []string{fmt.Sprintf("%d headers", len(h))}
	if ct := h.Get("Content-Type"); ct != "" {
		parts = append(parts, "Content-Type "+ct)
	}
	return strings.Join(append(parts, fmt.Sprintf("%d-byte body", len(out.Body))), ", ")
}
