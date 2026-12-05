// Package httpclient is a drop-in http.Client that sends every request through the HTTP
// connector's Nexus operation, which makes it from the Outbound Connector and retries it there.
// Code written for an *http.Client, such as a vendor SDK, uses it unchanged:
//
//	hc := httpclient.ForWorkflow(ctx)                     // in workflow code: ctx is the workflow.Context
//	hc := httpclient.ForActivity(ctx)                     // in an activity: ctx is its context.Context
//	hc := httpclient.New(temporalClient, "http-endpoint") // in any Go program
//
//	resp, err := hc.Get("https://api.example.com/items")
//
// ForWorkflow and ForActivity read the endpoint from the worker's calling plugin
// (httpcaller.Plugin). They use the worker's own data converter, and New the given client's, so
// payloads are encrypted with whatever codec those already have; give the Outbound Connector the
// same one (docs/encryption.md).
//
// What every form does with a request:
//
//   - A request body that isn't text (UTF-8) fails before anything starts: the contract's body is a
//     string.
//   - An Authorization header must name a secret: it holds the name of an HTTP_CONNECTOR_SECRET_*
//     variable on the Outbound Connector, which puts the key in its place, as in
//     "Bearer HTTP_CONNECTOR_SECRET_STRIPE" or just the name (sent as Bearer). Any other credential
//     would be stored in workflow history, visible to anyone who can read it, so the request fails
//     before anything starts. A basic auth header, as SetBasicAuth makes, is decoded and passed on
//     as "Basic user:NAME", which the Outbound Connector encodes again. A key in a query parameter
//     or another header, such as X-Api-Key, isn't checked: name the secret there too. A query
//     parameter that names a secret is passed as one of the connector's query parameters, where
//     the Outbound Connector fills it in (percent-encoded or not); it may appear only once.
//   - A URL with a user name or password in it fails before anything starts: use SetBasicAuth with
//     a secret's name as the password.
//   - The response comes back once the Outbound Connector has finished, retries included. A final
//     HTTP failure, such as a 404 or a 503 retried until the operation's timeout, is a normal
//     *http.Response, as http.Client returns one; a failure with no usable response (a host not
//     allowed, a network error, a request rejected at start) is an error, and errors.As finds the
//     Outbound Connector's ApplicationError in it.
//   - The Outbound Connector follows redirects (HTTP_CONNECTOR_ALLOW_REDIRECTS), so the client
//     never does: a 3xx is returned as it is. Bodies are text, at most 2 MiB, and not streamed.
//
// Caveats, by form:
//
//   - Workflow: don't set http.Client.Timeout or a deadline on the request's context: Go then uses
//     real timers, which aren't replay-safe. The operation has no timeout of its own, so the
//     Outbound Connector's maximum applies (HTTP_CONNECTOR_MAX_DURATION_MINUTES); for a shorter one
//     call httpcaller.Request with options. Vendor SDKs that sleep or start goroutines (many retry
//     with time.Sleep) aren't safe in workflow code: run them in an activity with ForActivity.
//   - Activity: the activity waits for the result, so its start-to-close timeout must cover the
//     call, including the Outbound Connector's retries, and be at least one Outbound Connector
//     attempt plus 10 seconds (70 seconds by default). It must make its calls in the same order on
//     every attempt, so a retry rejoins the right operations.
//   - Activity and any program: they start standalone Nexus operations, which the Temporal server
//     must have enabled (nexusoperation.enableStandalone on a dev server).
package httpclient

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"github.com/temporalio/nexus-connector-http/httpconnector"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/callplugin"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ForWorkflow is the drop-in client for workflow code. Each request is a Nexus operation started
// with the workflow's own Nexus client, so it is recorded in the workflow's history and replay is
// safe. The endpoint is the one the worker's calling plugin holds (httpcaller.Plugin); without the
// plugin, every request fails.
func ForWorkflow(ctx workflow.Context) *http.Client {
	return newClient(&workflowTransport{ctx: ctx})
}

// ForActivity is the drop-in client for an activity, given the activity's context. Each request is
// a standalone Nexus operation, started with the activity's own Temporal client. Its ID comes from
// the workflow run, the activity and the request's position among the activity's requests (the
// 2nd, ...), so a retried activity rejoins the operation its earlier attempt started, or gets the
// result of one that has finished, instead of sending the request again. The endpoint is the one
// the worker's calling plugin holds (httpcaller.Plugin).
func ForActivity(ctx context.Context) *http.Client {
	endpoint, err := callplugin.ActivityEndpoint(ctx, httpapi.HTTPService.ServiceName)
	return newClient(&clientTransport{
		c:        activity.GetClient(ctx),
		endpoint: endpoint,
		err:      err,
		nextID:   activityIDs(ctx),
		logger:   activity.GetLogger(ctx),
	})
}

// New is the drop-in client for any Go program: each request is a standalone Nexus operation,
// started with c on the Nexus endpoint endpoint, with a new random ID.
func New(c client.Client, endpoint string) *http.Client {
	return newClient(&clientTransport{
		c:        c,
		endpoint: endpoint,
		nextID:   func() string { return "http-" + rand.Text() },
		logger:   log.NewStructuredLogger(slog.Default()),
	})
}

func newClient(t http.RoundTripper) *http.Client {
	return &http.Client{
		Transport: t,
		// The Outbound Connector follows redirects itself, as HTTP_CONNECTOR_ALLOW_REDIRECTS says; a
		// 3xx it returns wasn't to be followed.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// workflowTransport sends requests from workflow code.
type workflowTransport struct {
	ctx workflow.Context
}

func (t *workflowTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	in, err := toInput(req, workflow.GetLogger(t.ctx))
	if err != nil {
		return nil, err
	}
	endpoint, err := callplugin.Endpoint(t.ctx, httpapi.HTTPService.ServiceName)
	if err != nil {
		return nil, err
	}
	var out httpapi.RequestOutput
	err = workflow.NewNexusClient(endpoint, httpapi.HTTPService.ServiceName).
		ExecuteOperation(t.ctx, httpapi.HTTPService.Request, in, workflow.NexusOperationOptions{}).Get(t.ctx, &out)
	return result(req, out, err)
}

// clientTransport sends requests as standalone Nexus operations, with a Temporal client.
type clientTransport struct {
	c        client.Client
	endpoint string
	err      error // why there is no endpoint
	nextID   func() string
	logger   log.Logger
}

// cancelTimeout is how long a request whose context ended waits to cancel its operation.
const cancelTimeout = 10 * time.Second

func (t *clientTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	in, err := toInput(req, t.logger)
	if err != nil {
		return nil, err
	}
	if t.err != nil {
		return nil, t.err
	}
	ctx := req.Context()
	opts := client.StartNexusOperationOptions{
		ID: t.nextID(),
		// A start with an ID already used starts nothing new: it attaches to the operation if it is
		// running, and is refused as already started if it has closed, whether it succeeded or
		// failed; then its result is fetched below. Either way the request is sent once.
		IDConflictPolicy: enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
		IDReusePolicy:    enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Summary:          string(in.MethodOrDefault()) + " " + in.URL,
	}
	if deadline, ok := ctx.Deadline(); ok {
		opts.ScheduleToCloseTimeout = time.Until(deadline)
		if opts.ScheduleToCloseTimeout <= 0 {
			return nil, context.DeadlineExceeded
		}
	}
	nc, err := t.c.NewNexusClient(client.NexusClientOptions{Endpoint: t.endpoint, Service: httpapi.HTTPService.ServiceName})
	if err != nil {
		return nil, err
	}
	h, err := nc.ExecuteOperation(ctx, httpapi.HTTPService.Request, in, opts)
	var started *serviceerror.NexusOperationExecutionAlreadyStarted
	switch {
	case errors.As(err, &started):
		h = t.c.GetNexusOperationHandle(client.GetNexusOperationHandleOptions{OperationID: opts.ID})
	case err != nil:
		return nil, err
	default: // started, or attached to the running operation
	}
	var out httpapi.RequestOutput
	err = h.Get(ctx, &out)
	if ctx.Err() != nil {
		cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelTimeout)
		defer cancel()
		if cerr := h.Cancel(cancelCtx, client.CancelNexusOperationOptions{Reason: "the HTTP request's context ended"}); cerr != nil {
			t.logger.Warn("Couldn't cancel the HTTP connector's operation", "operationID", opts.ID, "error", cerr)
		}
		return nil, context.Cause(ctx)
	}
	return result(req, out, err)
}

// activityIDs returns the operation IDs for an activity's requests, in order. The sequence is per
// activity attempt, shared by every client ForActivity makes in it, so each attempt numbers its
// requests the same way and a retry reaches the operations its earlier attempt started.
func activityIDs(ctx context.Context) func() string {
	info := activity.GetInfo(ctx)
	run := info.WorkflowExecution.ID + "/" + info.WorkflowExecution.RunID
	if info.WorkflowExecution.ID == "" { // a standalone activity
		run = info.ActivityRunID
	}
	base := "http-" + run + "/" + info.ActivityID
	key := fmt.Sprintf("%s#%d", base, info.Attempt)

	counters.Lock()
	n, ok := counters.m[key]
	if !ok {
		n = new(int)
		counters.m[key] = n
		// The activity's context ends when the activity does; the counter isn't needed after.
		context.AfterFunc(ctx, func() {
			counters.Lock()
			delete(counters.m, key)
			counters.Unlock()
		})
	}
	counters.Unlock()
	return func() string {
		counters.Lock()
		*n++
		seq := *n
		counters.Unlock()
		return fmt.Sprintf("%s/%d", base, seq)
	}
}

// counters holds each running activity attempt's count of requests.
var counters = struct {
	sync.Mutex
	m map[string]*int
}{m: map[string]*int{}}

// toInput turns req into the connector's input, after checking it can be sent: its body must be
// text, and an Authorization header must name a secret (see authorization). It closes req's body.
// Its errors are non-retryable ApplicationErrors: the request is wrong, and nothing was started.
func toInput(req *http.Request, logger log.Logger) (httpapi.RequestInput, error) {
	if req.URL.User != nil {
		err := temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"%s %s: the URL has a user name or password in it, which would be stored in workflow history and visible to anyone who can read it; "+
				"nothing was sent. Put the password in an %s* variable on the Outbound Connector and use SetBasicAuth(user, \"%sNAME\")",
			req.Method, req.URL.Redacted(), httpconnector.SecretEnvPrefix, httpconnector.SecretEnvPrefix), "", nil)
		logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return httpapi.RequestInput{}, err
	}
	in, err := splitQuery(req)
	if err != nil {
		logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
		return in, err
	}
	if req.Method != "" {
		m := httpapi.RequestInputMethod(req.Method)
		in.Method = &m
	}
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return in, fmt.Errorf("reading the request body: %w", err)
		}
		if !utf8.Valid(b) {
			logger.Error("Request body isn't text (UTF-8), so it can't be sent through the HTTP connector",
				"method", req.Method, "url", req.URL.Redacted(), "contentType", req.Header.Get("Content-Type"), "bodyBytes", len(b))
			return in, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
				"%s %s: the request body isn't text (UTF-8), so it can't be sent through the HTTP connector, whose body is a string; nothing was sent",
				req.Method, req.URL.Redacted()), "", nil)
		}
		if len(b) > 0 {
			body := string(b)
			in.Body = &body
		}
	}
	if len(req.Header) > 0 {
		h := make(map[string]string, len(req.Header))
		for k, vs := range req.Header {
			h[k] = strings.Join(vs, ", ")
		}
		// req.Header can hold a key that isn't canonical, such as "authorization": check every
		// spelling, or a credential could reach workflow history.
		for k, v := range h {
			if http.CanonicalHeaderKey(k) != "Authorization" {
				continue
			}
			a, err := authorization(v)
			if err != nil {
				logger.Error("Request not sent", "method", req.Method, "url", req.URL.Redacted(), "error", err)
				return in, err
			}
			h[k] = a
		}
		in.Headers = &httpapi.RequestInputHeaders{AdditionalProperties: h}
	}
	return in, nil
}

// checkSecretNames is httpconnector.CheckSecretNames as a non-retryable error: the request is
// wrong, and nothing was started.
func checkSecretNames(v string) error {
	if err := httpconnector.CheckSecretNames(v); err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error()+"; nothing was sent", "", nil)
	}
	return nil
}

// mayNameSecret reports whether v holds the secret prefix in any letter case.
func mayNameSecret(v string) bool {
	return strings.Contains(strings.ToUpper(v), httpconnector.SecretEnvPrefix)
}

// splitQuery is the input for req's URL: every query parameter that names a secret, in any letter
// case, moves to the input's query parameters, where the Outbound Connector fills it in or refuses
// a misspelled name (it never searches the URL),
// and the rest of the URL stays as it is. The input holds one value per parameter, so a repeated
// parameter that names a secret is refused.
func splitQuery(req *http.Request) (httpapi.RequestInput, error) {
	// Decoded, so a percent-encoded name is found too.
	q := req.URL.Query()
	params := map[string]string{}
	for k, vs := range q {
		if !slices.ContainsFunc(vs, mayNameSecret) {
			continue
		}
		if len(vs) > 1 {
			return httpapi.RequestInput{}, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
				"query parameter %q is repeated and names an %s* variable; the HTTP connector takes one value per query parameter, so nothing was sent",
				k, httpconnector.SecretEnvPrefix), "", nil)
		}
		params[k] = vs[0]
		q.Del(k)
	}
	if len(params) == 0 {
		return httpapi.RequestInput{URL: req.URL.String()}, nil // the query as it was
	}
	u := *req.URL
	u.RawQuery = q.Encode()
	return httpapi.RequestInput{URL: u.String(), QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: params}}, nil
}

// authorization is the Authorization header value v to pass on: v itself if it names a secret
// variable, or for basic auth with the name inside its base64 credentials, the plain form "Basic
// user:NAME", which the Outbound Connector encodes again with the secret in place. Anything else is
// a credential that would be stored in workflow history, so it is refused.
func authorization(v string) (string, error) {
	if err := checkSecretNames(v); err != nil {
		return "", err
	}
	if strings.Contains(v, httpconnector.SecretEnvPrefix) {
		return v, nil
	}
	if scheme, credentials, ok := strings.Cut(v, " "); ok && strings.EqualFold(scheme, "Basic") {
		if plain, err := base64.StdEncoding.DecodeString(credentials); err == nil {
			if err := checkSecretNames(string(plain)); err != nil {
				return "", err
			}
			if strings.Contains(string(plain), httpconnector.SecretEnvPrefix) {
				return "Basic " + string(plain), nil
			}
		}
	}
	return "", temporal.NewNonRetryableApplicationError(
		"the Authorization header doesn't name an "+httpconnector.SecretEnvPrefix+"* variable, so the credential would be stored in "+
			"workflow history and visible to anyone who can read it; nothing was sent. Set the API key to the name of an "+
			httpconnector.SecretEnvPrefix+"* variable on the Outbound Connector, such as "+httpconnector.SecretEnvPrefix+
			"STRIPE: the Outbound Connector puts the key in its place", "", nil)
}

// result is the response for req from the connector's out, or its error: a failure whose response
// has a non-2xx status is that response, as http.Client returns one; any other failure is an error.
// A 2xx failure means the response couldn't be returned (its body was too large or not text), so it
// is an error too.
func result(req *http.Request, out httpapi.RequestOutput, err error) (*http.Response, error) {
	if err != nil {
		var appErr *temporal.ApplicationError
		if !errors.As(err, &appErr) || appErr.Details(&out) != nil || out.StatusCode == 0 ||
			(out.StatusCode >= 200 && out.StatusCode < 300) {
			return nil, err
		}
	}
	header := http.Header{}
	for k, vs := range out.Headers.AdditionalProperties {
		header[k] = append([]string(nil), vs...)
	}
	return &http.Response{
		Status:        out.Status,
		StatusCode:    int(out.StatusCode),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Body:          io.NopCloser(strings.NewReader(out.Body)),
		ContentLength: int64(len(out.Body)),
		Request:       req,
	}, nil
}
