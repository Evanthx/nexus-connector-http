// Command starter runs CallerWorkflow once and prints the response. For testing only.
//
// With no flags it GETs https://httpbin.org/get, which echoes the request back. Flags choose a
// different request:
//
//	go run ./testcaller/starter -url https://httpbin.org/post -method POST -body '{"hello":"world"}'
//
// With -demo it runs DemoWorkflow instead, which GETs -url three times: with the calling plugin,
// with the drop-in http.Client, and with Nexus directly.
//
//	go run ./testcaller/starter -demo
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"github.com/temporalio/nexus-connector-http/testcaller"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

func main() {
	url := flag.String("url", "https://httpbin.org/get", "URL to request")
	method := flag.String("method", "GET", "HTTP method")
	body := flag.String("body", "", "Request body")
	demo := flag.Bool("demo", false, "Run DemoWorkflow: GET -url three ways (the calling plugin, the drop-in http.Client, Nexus directly)")
	timeout := flag.Duration("timeout", 0, "The Nexus operation's timeout, such as 10m; the Outbound Connector retries until shortly before it. 0 means none, so the Outbound Connector's maximum applies (25h by default)")
	flag.Parse()

	m := httpapi.RequestInputMethod(*method)
	headers := map[string]string{"X-Demo-Header": "nexus-connector-http"}
	req := httpapi.RequestInput{
		URL:         *url,
		Method:      &m,
		QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"source": "temporal-nexus"}},
		Headers:     &httpapi.RequestInputHeaders{AdditionalProperties: headers},
	}
	if *body != "" {
		req.Body = body
		headers["Content-Type"] = "application/json"
	}

	opts, err := testcaller.ClientOptions()
	if err != nil {
		log.Fatalf("Failed to load Temporal client configuration: %v", err)
	}
	c, err := client.Dial(opts)
	if err != nil {
		log.Fatalf("Failed to create Temporal client: %v", err)
	}
	defer c.Close()

	if *demo {
		if err := runDemo(c, *url); err != nil {
			log.Fatal(err)
		}
		return
	}

	run, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		ID:        "http-testcaller-" + time.Now().Format("20060102150405"),
		TaskQueue: testcaller.TaskQueue,
	}, testcaller.CallerWorkflow, req, *timeout)
	if err != nil {
		log.Fatalf("Failed to start the workflow: %v", err)
	}
	log.Printf("Started workflow %s", run.GetID())

	var resp httpapi.RequestOutput
	if err := run.Get(context.Background(), &resp); err != nil {
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) {
			retried := "retried until the timeout"
			if appErr.NonRetryable() {
				retried = "not retried"
			}
			var out httpapi.RequestOutput
			_ = appErr.Details(&out) // statusCode 0: no response
			log.Fatalf("Request failed (%s, status %d): %s", retried, out.StatusCode, appErr.Message())
		}
		log.Fatalf("Workflow failed: %v", err)
	}
	log.Printf("Response: %s (%d ms)\n%s", resp.Status, resp.DurationMillis, resp.Body)
}

// runDemo runs DemoWorkflow on url and prints what each way got.
func runDemo(c client.Client, url string) error {
	run, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		ID:        "http-testcaller-demo-" + time.Now().Format("20060102150405"),
		TaskQueue: testcaller.TaskQueue,
	}, testcaller.DemoWorkflow, url)
	if err != nil {
		return fmt.Errorf("failed to start the workflow: %w", err)
	}
	log.Printf("Started workflow %s", run.GetID())
	var result testcaller.DemoResult
	if err := run.Get(context.Background(), &result); err != nil {
		return fmt.Errorf("workflow failed: %w", err)
	}
	log.Printf("With the calling plugin (httpcaller.Request):\n%s", result.Plugin)
	log.Printf("With the drop-in http.Client (httpclient.ForWorkflow):\n%s", result.DropIn)
	log.Printf("With Nexus directly (workflow.NewNexusClient):\n%s", result.Direct)
	return nil
}
