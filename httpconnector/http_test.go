package httpconnector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

const testSecretVar = SecretEnvPrefix + "TEST"

// anySecretHost lets a send each secret variable set now to any host, for the tests that aren't
// about where secrets may go (see secretdomains_test.go). It returns a.
func anySecretHost(a *HTTPActivities) *HTTPActivities {
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, SecretEnvPrefix) {
			a.secretDomains[name] = nil
		}
	}
	return a
}

// headers is a request's headers.
func headers(kv map[string]string) *httpapi.RequestInputHeaders {
	return &httpapi.RequestInputHeaders{AdditionalProperties: kv}
}

// query is a request's query parameters, one name and value.
func query(name, v string) *httpapi.RequestInputQueryParams {
	return &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{name: v}}
}

// testWindow is the rate-limit window the tests use, independent of the environment.
const testWindow = 2 * time.Minute

// newWithWindow is HTTPActivities with the rate-limit window, any host allowed, no secret allowed
// anywhere, the default attempt timeout and a 25-hour maximum, reading secrets from the process's
// environment.
func newWithWindow(window time.Duration) *HTTPActivities {
	return New(Config{
		RateLimitWindow: window,
		AttemptTimeout:  DefaultAttemptTimeout,
		MaxDuration:     25 * time.Hour,
		SecretDomains:   map[string][]string{},
	}, settings.OS())
}

// New reads the requests' secrets from the env it is given, not the process's.
func TestNew_ReadsSecretsFromItsEnv(t *testing.T) {
	t.Setenv(SecretEnvPrefix+"PAGE", "from_the_process")
	env := settings.Map{SecretEnvPrefix + "PAGE": "from_the_env"}
	a := New(Config{AttemptTimeout: DefaultAttemptTimeout, SecretDomains: map[string][]string{SecretEnvPrefix + "PAGE": nil}}, env)

	req := httpapi.RequestInput{URL: "https://api.example.com", Headers: headers(map[string]string{"Authorization": SecretEnvPrefix + "PAGE"})}
	httpReq, err := build(t.Context(), a.env, req)
	require.NoError(t, err)
	require.Equal(t, "Bearer from_the_env", httpReq.Header.Get("Authorization"))
	require.Equal(t, []string{"from_the_env"}, secrets(a.env, req))
}

// runRequest runs Request in the activity test environment, so activity.GetLogger works.
// It runs against a, so the rate-limit cache keeps its state between calls.
func runRequest(t *testing.T, a *HTTPActivities, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(a.Request)

	val, err := env.ExecuteActivity(a.Request, req)
	if err != nil {
		return httpapi.RequestOutput{}, err
	}
	var resp httpapi.RequestOutput
	require.NoError(t, val.Get(&resp))
	return resp, nil
}

func appErr(t *testing.T, err error) *temporal.ApplicationError {
	t.Helper()
	var ae *temporal.ApplicationError
	require.ErrorAs(t, err, &ae)
	return ae
}

// requireKind asserts that ae is a connector error of kind: an empty Type, NonRetryable only for
// kindFinal, NextRetryDelay only for kindRateLimited, and exactly one detail, a RequestOutput,
// which it returns.
func requireKind(t *testing.T, kind failureKind, ae *temporal.ApplicationError) httpapi.RequestOutput {
	t.Helper()
	require.Empty(t, ae.Type(), "connector errors have no Type")
	require.Equal(t, kind == kindFinal, ae.NonRetryable(), "NonRetryable")
	if kind == kindRateLimited {
		require.Positive(t, ae.NextRetryDelay(), "NextRetryDelay")
	} else {
		require.Zero(t, ae.NextRetryDelay(), "NextRetryDelay")
	}
	var out httpapi.RequestOutput
	require.NoError(t, ae.Details(&out), "a RequestOutput detail")
	// Decoded details ignore a pointer with no detail left for it; details not yet encoded refuse it.
	const none = "no second detail"
	extra := httpapi.RequestOutput{Status: none}
	if err := ae.Details(&out, &extra); err != nil {
		require.EqualError(t, err, "too many arguments", "exactly one detail")
	} else {
		require.Equal(t, none, extra.Status, "exactly one detail")
	}
	return out
}

// countingServer answers every request with status and body, and counts the requests.
func countingServer(t *testing.T, status int, body string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func TestCategorizeError(t *testing.T) {
	for status, want := range map[int]failureKind{
		429: kindRateLimited,
		300: kindFinal,
		304: kindFinal,
		400: kindFinal,
		401: kindFinal,
		404: kindFinal,
		418: kindFinal,
		419: kindFinal,
		422: kindFinal,
		426: kindFinal,
		427: kindFinal,
		428: kindFinal,
		451: kindFinal,
		501: kindFinal,
		505: kindFinal,
		511: kindFinal,
		408: kindRetry,
		409: kindRetry,
		420: kindRetry,
		421: kindRetry,
		423: kindRetry,
		424: kindRetry,
		425: kindRetry,
		500: kindRetry,
		502: kindRetry,
		503: kindRetry,
		504: kindRetry,
	} {
		require.Equal(t, want, categorizeError(status), "status %d", status)
	}
}

func TestRequest_Success(t *testing.T) {
	type seen struct{ method, query, header, body string }
	got := make(chan seen, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- seen{r.Method, r.URL.Query().Get("foo"), r.Header.Get("X-H"), string(b)}
		w.Header().Set("X-Resp", "ok")
		w.WriteHeader(201)
		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()

	resp, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{
		URL:         srv.URL,
		Method:      new(httpapi.RequestInputMethodPost),
		QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"foo": "bar"}},
		Headers:     &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"X-H": "hv"}},
		Body:        new(`{"a":1}`),
	})
	require.NoError(t, err)
	require.Equal(t, seen{"POST", "bar", "hv", `{"a":1}`}, <-got)
	require.Equal(t, int64(201), resp.StatusCode)
	require.Equal(t, "201 Created", resp.Status)
	require.Equal(t, "hello", resp.Body)
	require.Equal(t, []string{"ok"}, resp.Headers.AdditionalProperties["X-Resp"])
}

func TestRequest_DefaultsToGet(t *testing.T) {
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Method
	}))
	defer srv.Close()

	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
	require.NoError(t, err)
	require.Equal(t, http.MethodGet, <-got)
}

// Each non-2xx status fails with its type and retryability, and the error carries the response.
// itemsServer is a small API: GET /greeting returns a short text body, POST /items creates an
// item from a JSON body and returns it with an ID, and anything else fails with a JSON error.
func itemsServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/greeting":
			_, _ = io.WriteString(w, "hi")
		case r.Method == http.MethodPost && r.URL.Path == "/items":
			var item struct{ Name string }
			if err := json.NewDecoder(r.Body).Decode(&item); err != nil || item.Name == "" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":"name is required"}`)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"42","name":"`+item.Name+`"}`)
		case r.URL.Path == "/broken":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "try later")
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"not found"}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// A GET and a POST each return the endpoint's status code and body: as the result on success,
// and in the error's details on failure.
func TestRequest_GETAndPOST(t *testing.T) {
	srv := itemsServer(t)
	get := func(path string) httpapi.RequestInput {
		return httpapi.RequestInput{URL: srv.URL + path}
	}
	post := func(path, body string) httpapi.RequestInput {
		return httpapi.RequestInput{
			URL:     srv.URL + path,
			Method:  new(httpapi.RequestInputMethodPost),
			Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"Content-Type": "application/json"}},
			Body:    new(body),
		}
	}
	for _, tc := range []struct {
		name       string
		req        httpapi.RequestInput
		wantStatus int64
		wantBody   string
		wantErr    *failureKind // nil for success
	}{
		{"GET succeeds with a short body", get("/greeting"), 200, "hi", nil},
		{"POST succeeds and returns the created item", post("/items", `{"name":"widget"}`), 201, `{"id":"42","name":"widget"}`, nil},
		{"GET of a missing resource fails with its body", get("/nothing"), 404, `{"error":"not found"}`, new(kindFinal)},
		{"POST of an invalid item fails with its body", post("/items", `{}`), 400, `{"error":"name is required"}`, new(kindFinal)},
		{"GET of a failing endpoint fails with its body", get("/broken"), 503, "try later", new(kindRetry)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := runRequest(t, newWithWindow(testWindow), tc.req)
			if tc.wantErr != nil {
				resp = requireKind(t, *tc.wantErr, appErr(t, err))
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantStatus, resp.StatusCode)
			require.Equal(t, tc.wantBody, resp.Body)
		})
	}
}

func TestRequest_Classifies(t *testing.T) {
	for _, tc := range []struct {
		status       int
		wantKind     failureKind
		wantNonRetry bool
	}{
		{429, kindRateLimited, false}, // retried after the window via NextRetryDelay
		{401, kindFinal, true},
		{404, kindFinal, true},
		{408, kindRetry, false},
		{500, kindRetry, false},
	} {
		srv, _ := countingServer(t, tc.status, "why")
		_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
		ae := appErr(t, err)
		resp := requireKind(t, tc.wantKind, ae)
		require.Equal(t, tc.wantNonRetry, ae.NonRetryable(), "status %d", tc.status)

		require.Equal(t, int64(tc.status), resp.StatusCode)
		require.Equal(t, "why", resp.Body)
	}
}

// A server that can't be reached fails with a retryable error.
func TestRequest_NetworkFailureIsRetryable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()

	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: url})
	ae := appErr(t, err)
	requireKind(t, kindRetry, ae)
	require.False(t, ae.NonRetryable())
}

// shortRequests makes a's requests time out after 1s.
func shortRequests(a *HTTPActivities) *HTTPActivities {
	a.attemptTimeout = requestMargin + time.Second
	return a
}

// A server slower than the request timeout fails with a retryable error.
func TestRequest_TimeoutIsRetryable(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	start := time.Now()
	_, err := runRequest(t, shortRequests(newWithWindow(testWindow)), httpapi.RequestInput{URL: srv.URL})
	ae := appErr(t, err)
	requireKind(t, kindRetry, ae)
	require.False(t, ae.NonRetryable())
	require.Equal(t, fmt.Sprintf("calling %s: no response within 1s", srv.URL), ae.Message())
	require.Less(t, time.Since(start), 3*time.Second, "the request times out, not the attempt")
}

// A response whose body is still arriving when the request timeout runs out fails with a retryable
// error that names the timeout.
func TestRequest_BodyTimeoutIsRetryable(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)

	start := time.Now()
	_, err := runRequest(t, shortRequests(newWithWindow(testWindow)), httpapi.RequestInput{URL: srv.URL})
	ae := appErr(t, err)
	requireKind(t, kindRetry, ae)
	require.False(t, ae.NonRetryable())
	require.Equal(t, fmt.Sprintf("reading the response from %s: not finished within 1s", srv.URL), ae.Message())
	require.Less(t, time.Since(start), 3*time.Second, "the request times out, not the attempt")
}

// A TLS certificate that doesn't verify fails with a non-retryable error: the next attempt
// would get the same certificate.
func TestRequest_BadCertificateIsNonRetryable(t *testing.T) {
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	defer srv.Close()

	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.True(t, ae.NonRetryable())
	require.Contains(t, ae.Message(), "tls: failed to verify certificate")
}

// A request that can't be made fails with a non-retryable error, without being sent.
func TestRequest_InvalidRequestIsNotSent(t *testing.T) {
	srv, hits := countingServer(t, 200, "")
	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL, QueryParams: query("key", SecretEnvPrefix+"UNSET")})
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.True(t, ae.NonRetryable())
	require.Zero(t, hits.Load())
}

// An invalid request is reported as invalid even while its rate-limit key is cached: retrying it
// after the window would fail anyway.
func TestRequest_InvalidBeatsRateLimit(t *testing.T) {
	a := newWithWindow(testWindow)
	req := httpapi.RequestInput{URL: "ftp://x.test"}
	a.lim.mark(RateLimitKey(req), time.Now(), a.lim.ttl)

	_, err := runRequest(t, a, req)
	requireKind(t, kindFinal, appErr(t, err))
}

// A live cache entry fails the call without sending it, and the next attempt
// waits until the entry expires.
func TestRequest_GateBlocksWhenCached(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	srv, hits := countingServer(t, 200, "")
	a := anySecretHost(newWithWindow(testWindow))
	req := httpapi.RequestInput{URL: srv.URL, Headers: headers(map[string]string{"Authorization": "Basic bob:" + testSecretVar})}
	a.lim.mark(RateLimitKey(req), time.Now().Add(-20*time.Second), a.lim.ttl) // 20s of the window gone

	_, err := runRequest(t, a, req)
	ae := appErr(t, err)
	requireKind(t, kindRateLimited, ae)
	require.False(t, ae.NonRetryable())
	require.Zero(t, hits.Load())
	require.InDelta(t, testWindow-20*time.Second, ae.NextRetryDelay(), float64(2*time.Second))
}

// A 429 caches the key and delays the next attempt by the whole window.
func TestRequest_429CachesKey(t *testing.T) {
	srv, _ := countingServer(t, 429, "")
	a := newWithWindow(testWindow)
	req := httpapi.RequestInput{URL: srv.URL}
	key := RateLimitKey(req)
	require.Zero(t, a.lim.remaining(key, time.Now()))

	_, err := runRequest(t, a, req)
	ae := appErr(t, err)
	requireKind(t, kindRateLimited, ae)
	require.Equal(t, testWindow, ae.NextRetryDelay())
	require.Positive(t, a.lim.remaining(key, time.Now()))
}

// A 429's Retry-After, in seconds or as an HTTP date, sets the wait, for this call and for every
// call with its key, when it is shorter than the window. Otherwise the window does.
func TestRequest_429RetryAfter(t *testing.T) {
	inSecs := func(d time.Duration) string { return strconv.Itoa(int(d / time.Second)) }
	date := func(d time.Duration) string { return time.Now().Add(d).UTC().Format(http.TimeFormat) }
	for _, tc := range []struct {
		name, header string
		want         time.Duration
	}{
		{"seconds", "10", 10 * time.Second},
		{"date", date(30 * time.Second), 30 * time.Second},
		{"seconds longer than the window", inSecs(testWindow + time.Second), testWindow},
		{"date later than the window", date(testWindow + time.Minute), testWindow},
		{"huge seconds", "99999999999999999", testWindow},
		{"none", "", testWindow},
		{"zero", "0", testWindow},
		{"past date", date(-time.Minute), testWindow},
		{"unparseable", "soon", testWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.header != "" {
					w.Header().Set("Retry-After", tc.header)
				}
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			defer srv.Close()
			a := newWithWindow(testWindow)
			req := httpapi.RequestInput{URL: srv.URL}

			_, err := runRequest(t, a, req)
			ae := appErr(t, err)
			requireKind(t, kindRateLimited, ae)
			// An HTTP date has whole seconds, so it can come out up to a second short.
			require.InDelta(t, tc.want, ae.NextRetryDelay(), float64(time.Second))
			require.InDelta(t, tc.want, a.lim.remaining(RateLimitKey(req), time.Now()), float64(time.Second))
		})
	}
}

// The rate-limit window starts when the 429 arrives, not when the request was sent, so a slow 429
// doesn't shorten it.
func TestRequest_WindowStartsAtThe429(t *testing.T) {
	const slow = time.Second
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(slow) //nolint:forbidigo // a server that answers slowly is what this test is about
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	a := newWithWindow(testWindow)
	req := httpapi.RequestInput{URL: srv.URL}

	_, err := runRequest(t, a, req)
	requireKind(t, kindRateLimited, appErr(t, err))
	require.Greater(t, a.lim.remaining(RateLimitKey(req), time.Now()), testWindow-slow/2)
}

// A success clears its key, even one another call marked while this request was in flight, and
// leaves other keys alone.
func TestRequest_SuccessClearsKey(t *testing.T) {
	a := newWithWindow(testWindow)
	var key string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.lim.mark(key, time.Now(), a.lim.ttl) // a concurrent call got a 429 for the same key
	}))
	defer srv.Close()
	req := httpapi.RequestInput{URL: srv.URL}
	key = RateLimitKey(req)
	a.lim.mark("other", time.Now(), a.lim.ttl)

	_, err := runRequest(t, a, req)
	require.NoError(t, err)
	require.Zero(t, a.lim.remaining(key, time.Now()))
	require.Positive(t, a.lim.remaining("other", time.Now()))
}

// A 429 limits only its own URL and caller: the same URL with another secret or none, and the same
// secret on another URL, still go out, and their successes don't reopen the limited key.
func TestRequest_429LimitsOnlyItsOwnKey(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	t.Setenv(SecretEnvPrefix+"OTHER", "0th3r")
	var mu sync.Mutex
	hits := map[string]int{} // "Authorization path" -> requests received
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		mu.Lock()
		hits[auth+" "+r.URL.Path]++
		mu.Unlock()
		if auth == "Bearer s3cr3t" && r.URL.Path == "/a" {
			w.WriteHeader(http.StatusTooManyRequests)
		}
	}))
	defer srv.Close()
	a := anySecretHost(newWithWindow(testWindow))
	withKey := func(path, name string) httpapi.RequestInput {
		return httpapi.RequestInput{URL: srv.URL + path, Headers: headers(map[string]string{"Authorization": name})}
	}
	limited := withKey("/a", testSecretVar)

	_, err := runRequest(t, a, limited)
	requireKind(t, kindRateLimited, appErr(t, err))

	for name, req := range map[string]httpapi.RequestInput{
		"another secret, same URL": withKey("/a", SecretEnvPrefix+"OTHER"),
		"same secret, another URL": withKey("/b", testSecretVar),
		"no credentials, same URL": {URL: srv.URL + "/a"},
	} {
		_, err := runRequest(t, a, req)
		require.NoError(t, err, name)
	}

	_, err = runRequest(t, a, limited)
	requireKind(t, kindRateLimited, appErr(t, err))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, map[string]int{"Bearer s3cr3t /a": 1, "Bearer 0th3r /a": 1, " /a": 1, "Bearer s3cr3t /b": 1}, hits,
		"the limited key must not be sent again")
}

// Retryable errors leave the next attempt's delay to the retry policy; rate-limited errors set it
// to the window with NextRetryDelay.
func TestRequest_RetryDelays(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   time.Duration
	}{
		{503, 0},
		{408, 0},
		{429, testWindow},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			srv, _ := countingServer(t, tc.status, "")
			_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
			ae := appErr(t, err)
			require.False(t, ae.NonRetryable())
			require.Equal(t, tc.want, ae.NextRetryDelay())
		})
	}
}

// The retry policy backs off 5s, then three times longer each attempt, at most 5m apart.
func TestActivityOptions_RetryPolicy(t *testing.T) {
	p := newWithWindow(testWindow).ActivityOptions("id", time.Hour).RetryPolicy
	require.Equal(t, 5*time.Second, p.InitialInterval)
	require.InDelta(t, 3.0, p.BackoffCoefficient, 0)
	require.Equal(t, 5*time.Minute, p.MaximumInterval)
	require.Zero(t, p.MaximumAttempts, "only the ScheduleToCloseTimeout ends the retries")
}

// runRemapped runs an activity that calls Request and, on success, applies status instead, as
// a library caller does when a 2xx body says the request failed.
func runRemapped(t *testing.T, a *HTTPActivities, req httpapi.RequestInput, status int) error {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivityWithOptions(func(ctx context.Context, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
		out, err := a.Request(ctx, req)
		if err != nil {
			return httpapi.RequestOutput{}, err
		}
		return httpapi.RequestOutput{}, a.ApplyStatus(ctx, req, status, out)
	}, activity.RegisterOptions{Name: "Remapped"})
	_, err := env.ExecuteActivity("Remapped", req)
	return err
}

// A 200 the caller remaps to 429 marks the rate-limit key, as a real 429 does: the activity waits
// the window, and the next request with the same key isn't sent.
func TestApplyStatus_RemappedRateLimit(t *testing.T) {
	srv, hits := countingServer(t, 200, "slow down")
	a := newWithWindow(testWindow)
	req := httpapi.RequestInput{URL: srv.URL}

	err := runRemapped(t, a, req, http.StatusTooManyRequests)
	ae := appErr(t, err)
	requireKind(t, kindRateLimited, ae)
	require.Equal(t, testWindow, ae.NextRetryDelay())
	require.Equal(t, fmt.Sprintf("%s returned status 200, treated as 429", srv.URL), ae.Message())
	var out httpapi.RequestOutput
	require.NoError(t, ae.Details(&out))
	require.Equal(t, int64(200), out.StatusCode)
	require.Equal(t, "slow down", out.Body)

	_, err = runRequest(t, a, req)
	requireKind(t, kindRateLimited, appErr(t, err))
	require.Equal(t, int32(1), hits.Load(), "the second request must be held back by the cache")
}

// A 200 the caller remaps to 503 is retried as a real 503 is, with the retry policy's backoff.
func TestApplyStatus_RemappedRetryable(t *testing.T) {
	srv, _ := countingServer(t, 200, "try again later")
	a := newWithWindow(testWindow)
	req := httpapi.RequestInput{URL: srv.URL}

	ae := appErr(t, runRemapped(t, a, req, http.StatusServiceUnavailable))
	requireKind(t, kindRetry, ae)
	require.False(t, ae.NonRetryable())
	require.Zero(t, ae.NextRetryDelay())
}

// A 200 the caller remaps to a 4xx fails with a non-retryable error.
func TestApplyStatus_RemappedNonRetryable(t *testing.T) {
	srv, _ := countingServer(t, 200, "no such item")
	err := runRemapped(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL}, http.StatusNotFound)
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.True(t, ae.NonRetryable())
}

// The rate-limit key is the URL plus the secret variables the request names, by name, sorted, once
// each, wherever they are, after the user for plain basic auth; else anon.
func TestRateLimitKey(t *testing.T) {
	require.Equal(t, "https://x.test|anon", RateLimitKey(httpapi.RequestInput{URL: "https://x.test"}))
	require.Equal(t, "https://x.test|bob@"+testSecretVar, RateLimitKey(httpapi.RequestInput{
		URL: "https://x.test", Headers: headers(map[string]string{"authorization": "Basic bob:" + testSecretVar}),
	}))
	require.Equal(t, "https://x.test|"+testSecretVar, RateLimitKey(httpapi.RequestInput{URL: "https://x.test", QueryParams: query("key", testSecretVar)}))
	require.Equal(t, "https://x.test|"+SecretEnvPrefix+"OTHER,"+testSecretVar, RateLimitKey(httpapi.RequestInput{
		URL:         "https://x.test",
		Headers:     headers(map[string]string{"Authorization": testSecretVar, "X-Key": testSecretVar}),
		QueryParams: query("key", SecretEnvPrefix+"OTHER"),
	}))
	alice := RateLimitKey(httpapi.RequestInput{URL: "https://x.test", Headers: headers(map[string]string{"Authorization": "Basic alice:" + testSecretVar})})
	bob := RateLimitKey(httpapi.RequestInput{URL: "https://x.test", Headers: headers(map[string]string{"Authorization": "Basic bob:" + testSecretVar})})
	require.NotEqual(t, alice, bob, "basic auth users of one secret are different callers")
	require.NotContains(t, alice, "s3cr3t")
	require.Equal(t, "https://x.test?key="+testSecretVar+"|anon", RateLimitKey(httpapi.RequestInput{URL: "https://x.test?key=" + testSecretVar, Body: new(testSecretVar)}),
		"the URL and body are never searched")
}

// An Authorization header that is only a secret variable's name is sent as "Bearer <value>",
// whatever the header key's case; a name after another scheme is replaced in place; any other
// Authorization value is sent as it is. The value never appears in the error message.
func TestRequest_AuthorizationFromEnvVar(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Get("Authorization")
		w.WriteHeader(403)
	}))
	defer srv.Close()

	for header, want := range map[string]string{
		testSecretVar:             "Bearer s3cr3t",
		"Bearer " + testSecretVar: "Bearer s3cr3t",
		"Token " + testSecretVar:  "Token s3cr3t",
		"Bearer literal":          "Bearer literal",
	} {
		_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
			URL:     srv.URL,
			Headers: headers(map[string]string{"authorization": header}),
		})
		require.Equal(t, want, <-got, header)
		ae := appErr(t, err)
		requireKind(t, kindFinal, ae)
		require.NotContains(t, ae.Error(), "s3cr3t")
	}
}

// A secret name in a query parameter is replaced with the key. It never appears in the error
// message.
func TestRequest_APIKeyAsQueryParam(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.URL.Query().Get("key")
		w.WriteHeader(403)
	}))
	defer srv.Close()

	_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:         srv.URL,
		QueryParams: query("key", testSecretVar),
	})
	require.Equal(t, "s3cr3t", <-got)
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.NotContains(t, ae.Error(), "s3cr3t")
}

// A request that fails on the network doesn't put the URL it sent, which has the API key in its
// query, in the error message.
func TestRequest_NetworkErrorHidesAPIKey(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	srv := httptest.NewServer(nil)
	srv.Close()

	_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:         srv.URL,
		QueryParams: query("key", testSecretVar),
	})
	ae := appErr(t, err)
	requireKind(t, kindRetry, ae)
	require.Contains(t, ae.Error(), "connection refused")
	require.NotContains(t, ae.Error(), "s3cr3t")
}

// A redirect whose Location can't be parsed is returned as the response, final, with the API key
// redacted from it and the error, even when the server echoes it, escaped, in the Location header.
func TestRequest_RedirectErrorHidesAPIKey(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t/x")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "/%zz?"+r.URL.RawQuery) // unparseable
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()

	_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:         srv.URL,
		QueryParams: query("key", testSecretVar),
	})
	ae := appErr(t, err)
	out := requireKind(t, kindFinal, ae)
	location := strings.Join(out.Headers.AdditionalProperties["Location"], "")
	require.Contains(t, location, "[REDACTED]")
	require.NotContains(t, location, "s3cr3t")
	require.NotContains(t, ae.Error(), "s3cr3t")
}

// trustTLS makes Request, which uses http.DefaultTransport, trust srv's test certificate for
// the rest of the test. It changes a process-wide value, so a test that uses it can't run in
// parallel.
func trustTLS(t *testing.T, srv *httptest.Server) {
	t.Helper()
	transport, ok := http.DefaultTransport.(*http.Transport)
	require.True(t, ok)
	transport.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig
	t.Cleanup(func() { transport.TLSClientConfig = nil })
}

// A redirect from https to http isn't followed, so nothing goes to the http server, credentials
// included. The redirect itself fails, not retried, with its response.
func TestRequest_NoRedirectFromHTTPSToHTTP(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	plain, hits := countingServer(t, 200, "")
	srv := httptest.NewTLSServer(http.RedirectHandler(plain.URL, http.StatusFound))
	defer srv.Close()
	trustTLS(t, srv)
	a := anySecretHost(newWithWindow(testWindow))
	a.allowRedirects = true

	_, err := runRequest(t, a, httpapi.RequestInput{
		URL:     srv.URL,
		Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"Authorization": testSecretVar}},
	})
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	var out httpapi.RequestOutput
	require.NoError(t, ae.Details(&out))
	require.Equal(t, int64(http.StatusFound), out.StatusCode)
	require.Equal(t, []string{plain.URL}, out.Headers.AdditionalProperties["Location"])
	require.Zero(t, hits.Load())
}

// A secret the endpoint echoes back is redacted from the response's headers and body, as is and
// as escaped in JSON.
func TestRequest_RedactsEchoedSecrets(t *testing.T) {
	t.Setenv(testSecretVar, `s3cr\3t`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		echo, err := json.Marshal(map[string]string{"key": key})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("X-Echo", key)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, key+" "+string(echo))
	}))
	defer srv.Close()

	_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:         srv.URL,
		QueryParams: query("key", testSecretVar),
	})
	ae := appErr(t, err)
	var out httpapi.RequestOutput
	require.NoError(t, ae.Details(&out))
	require.Equal(t, `[REDACTED] {"key":"[REDACTED]"}`, out.Body)
	require.Equal(t, []string{"[REDACTED]"}, out.Headers.AdditionalProperties["X-Echo"])
}

// A secret filled into the middle of a header value is redacted where the endpoint echoes it alone.
func TestRequest_RedactsAuthorizationCredentials(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "token "+strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	}))
	defer srv.Close()

	out, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:     srv.URL,
		Headers: headers(map[string]string{"Authorization": "Bearer " + testSecretVar}),
	})
	require.NoError(t, err)
	require.Equal(t, "token [REDACTED]", out.Body)
}

// A secret Go quotes in an error message, escaping its backslash, is redacted too.
func TestRequest_RedirectErrorHidesQuotedAPIKey(t *testing.T) {
	t.Setenv(testSecretVar, `s3cr\3t`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "/%zz?"+r.URL.Query().Get("key")) // unparseable
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()

	_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:         srv.URL,
		QueryParams: query("key", testSecretVar),
	})
	ae := appErr(t, err)
	out := requireKind(t, kindFinal, ae)
	location := strings.Join(out.Headers.AdditionalProperties["Location"], "")
	require.Contains(t, location, "[REDACTED]")
	for _, s := range []string{ae.Error(), location} {
		require.NotContains(t, s, `s3cr\\3t`)
		require.NotContains(t, s, `s3cr\3t`)
	}
}

// Redirects stop after maxRedirects, as with http.Client's default policy.
func TestRequest_RedirectLimit(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Redirect(w, r, "/again", http.StatusFound)
	}))
	defer srv.Close()

	a := newWithWindow(testWindow)
	a.allowRedirects = true
	_, err := runRequest(t, a, httpapi.RequestInput{URL: srv.URL})
	require.ErrorContains(t, err, "stopped after 10 redirects")
	require.Equal(t, int32(maxRedirects), hits.Load())
}

// A body of up to maxResponseBytes is returned; a longer one fails with a non-retryable
// error, with the status but not the body, instead of being read into memory.
func TestRequest_ResponseSizeLimit(t *testing.T) {
	for _, tc := range []struct {
		size    int
		wantErr bool
	}{{maxResponseBytes, false}, {maxResponseBytes + 1, true}, {10 * maxResponseBytes, true}} {
		srv, _ := countingServer(t, 200, strings.Repeat("x", tc.size))
		out, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
		if !tc.wantErr {
			require.NoError(t, err)
			require.Len(t, out.Body, tc.size)
			continue
		}
		ae := appErr(t, err)
		requireKind(t, kindFinal, ae)
		require.True(t, ae.NonRetryable())
		require.Equal(t, fmt.Sprintf("%s returned status 200, but its body is over the Outbound Connector's 2 MiB limit, so the response isn't returned", srv.URL), ae.Message())
	}
}

// A secret name in any header's value is replaced in place, wherever it is in the value.
func TestRequest_SecretInPlaceInHeader(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Get("X-Api-Key")
	}))
	defer srv.Close()

	_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:     srv.URL,
		Headers: headers(map[string]string{"X-Api-Key": "key=" + testSecretVar + "; v=1"}),
	})
	require.NoError(t, err)
	require.Equal(t, "key=s3cr3t; v=1", <-got)
}

// The URL and the body are never searched for secret names: they are sent as they are, and the
// secret isn't read.
func TestRequest_URLAndBodyNotSearched(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	type seen struct{ query, body string }
	got := make(chan seen, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- seen{r.URL.Query().Get("key"), string(b)}
	}))
	defer srv.Close()

	// No secret may go anywhere (newWithWindow), so a secret found would fail the request.
	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{
		URL:    srv.URL + "?key=" + testSecretVar,
		Method: new(httpapi.RequestInputMethodPost),
		Body:   new(`{"key":"` + testSecretVar + `"}`),
	})
	require.NoError(t, err)
	require.Equal(t, seen{testSecretVar, `{"key":"` + testSecretVar + `"}`}, <-got)
}

// "Basic user:NAME" in Authorization, not base64, is sent as basic auth with the secret as the
// password, whatever the scheme's case. The key never appears in the error message, and an echo of
// the encoded header is redacted. Credentials already encoded are sent as they are.
func TestRequest_BasicAuth(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	type creds struct {
		user, pass string
		ok         bool
	}
	got := make(chan creds, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		got <- creds{u, p, ok}
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, r.Header.Get("Authorization"))
	}))
	defer srv.Close()

	for _, scheme := range []string{"Basic", "basic"} {
		_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
			URL:     srv.URL,
			Headers: headers(map[string]string{"Authorization": scheme + " bob:" + testSecretVar}),
		})
		require.Equal(t, creds{"bob", "s3cr3t", true}, <-got)
		ae := appErr(t, err)
		require.NotContains(t, ae.Error(), "s3cr3t")
		var out httpapi.RequestOutput
		require.NoError(t, ae.Details(&out))
		require.Equal(t, "Basic [REDACTED]", out.Body)
	}

	_, _ = runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{
		URL:     srv.URL,
		Headers: headers(map[string]string{"Authorization": "Basic Ym9iOnB3"}), // bob:pw
	})
	require.Equal(t, creds{"bob", "pw", true}, <-got)

	// The key as the user with an empty password, Stripe-style, is encoded too.
	_, _ = runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:     srv.URL,
		Headers: headers(map[string]string{"Authorization": "Basic " + testSecretVar + ":"}),
	})
	require.Equal(t, creds{"s3cr3t", "", true}, <-got)

	// A secret that already holds the base64 credentials is put in place, not encoded again.
	t.Setenv(SecretEnvPrefix+"ENCODED", "Ym9iOnB3") // bob:pw
	_, _ = runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:     srv.URL,
		Headers: headers(map[string]string{"Authorization": "Basic " + SecretEnvPrefix + "ENCODED"}),
	})
	require.Equal(t, creds{"bob", "pw", true}, <-got)
}

// A name without the prefix is never a secret: it is sent as it is, even when a variable of that
// name is set. A caller must not be able to send any of the Outbound Connector's environment to a
// URL it chooses.
func TestRequest_OnlyPrefixedNamesAreSecrets(t *testing.T) {
	t.Setenv("TEMPORAL_API_KEY_FOR_TEST", "s3cr3t")
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Get("Authorization")
	}))
	defer srv.Close()

	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{
		URL: srv.URL, Headers: headers(map[string]string{"Authorization": "TEMPORAL_API_KEY_FOR_TEST"}),
	})
	require.NoError(t, err)
	require.Equal(t, "TEMPORAL_API_KEY_FOR_TEST", <-got)
}

// The contract limits method to a fixed set of upper-case names, so a request with any other
// method is rejected when it is decoded, before the operation or the activity sees it.
func TestContract_RejectsUnlistedMethod(t *testing.T) {
	for _, method := range []string{"FROB", "get"} {
		var req httpapi.RequestInput
		err := json.Unmarshal([]byte(`{"url":"https://x.test","method":"`+method+`"}`), &req)
		ae := appErr(t, err)
		require.Equal(t, "PayloadValidationError", ae.Type())
		var violations []httpapi.Violation
		require.NoError(t, ae.Details(&violations))
		require.Len(t, violations, 1)
		require.Equal(t, "method", violations[0].Path)
	}
}

func TestValidate(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	t.Setenv(SecretEnvPrefix+"EMPTY", "")
	t.Setenv(SecretEnvPrefix+"NEWLINE", "s3cr3t\n")
	for _, tc := range []struct {
		name    string
		req     httpapi.RequestInput
		wantErr string // empty: valid
	}{
		{"https", httpapi.RequestInput{URL: "https://x.test/a?b=c"}, ""},
		{"http with method", httpapi.RequestInput{URL: "http://x.test", Method: new(httpapi.RequestInputMethodDelete)}, ""},
		{"query key", httpapi.RequestInput{URL: "https://x.test", QueryParams: query("key", testSecretVar)}, ""},
		{"empty URL", httpapi.RequestInput{}, "scheme must be http or https"},
		{"relative URL", httpapi.RequestInput{URL: "/path"}, "scheme must be http or https"},
		{"other scheme", httpapi.RequestInput{URL: "ftp://x.test"}, "scheme must be http or https"},
		{"no host", httpapi.RequestInput{URL: "https:///path"}, "no host"},
		{"unparseable URL", httpapi.RequestInput{URL: "https://x.test/%zz"}, "invalid URL"},
		{"bad method", httpapi.RequestInput{URL: "https://x.test", Method: new(httpapi.RequestInputMethod("BAD METHOD"))}, "can't build the request"},
		{"query key unset", httpapi.RequestInput{URL: "https://x.test", QueryParams: query("key", SecretEnvPrefix+"UNSET")}, "unset or empty"},
		{"query key empty", httpapi.RequestInput{URL: "https://x.test", QueryParams: query("key", "k-"+SecretEnvPrefix+"EMPTY")}, "unset or empty"},
		{"domains list as a key", httpapi.RequestInput{URL: "https://x.test", QueryParams: query("key", testSecretVar+SecretDomainsSuffix)}, "isn't a secret"},
		{"authorization from a variable", httpapi.RequestInput{URL: "https://x.test", Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"Authorization": testSecretVar},
		}}, ""},
		{"authorization from an unset variable", httpapi.RequestInput{URL: "https://x.test", Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"Authorization": SecretEnvPrefix + "UNSET"},
		}}, `"` + SecretEnvPrefix + `UNSET" is unset or empty`},
		{"header value with a newline", httpapi.RequestInput{URL: "https://x.test", Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"X-A": "a\r\nX-B: b"},
		}}, `header "X-A" has an invalid value`},
		{"header name with a space", httpapi.RequestInput{URL: "https://x.test", Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"X A": "a"},
		}}, `invalid header name "X A"`},
		{"authorization variable with a newline", httpapi.RequestInput{URL: "https://x.test", Headers: &httpapi.RequestInputHeaders{
			AdditionalProperties: map[string]string{"Authorization": SecretEnvPrefix + "NEWLINE"},
		}}, `header "Authorization" has an invalid value`},
		{"basic with a key", httpapi.RequestInput{URL: "https://x.test", Headers: headers(map[string]string{"Authorization": "Basic bob:" + testSecretVar})}, ""},
		{"basic with an unset key", httpapi.RequestInput{URL: "https://x.test", Headers: headers(map[string]string{
			"Authorization": "Basic bob:" + SecretEnvPrefix + "UNSET",
		})}, `"` + SecretEnvPrefix + `UNSET" is unset or empty`},
		{"lower-case name in a query parameter", httpapi.RequestInput{URL: "https://x.test", QueryParams: query("key", "http_connector_secret_test")},
			`"http_connector_secret_test" isn't a secret name the Outbound Connector can fill in: write it as "HTTP_CONNECTOR_SECRET_TEST"`},
		{"mixed-case name in a header", httpapi.RequestInput{URL: "https://x.test", Headers: headers(map[string]string{"X-Key": SecretEnvPrefix + "Test"})},
			`"HTTP_CONNECTOR_SECRET_Test" isn't a secret name the Outbound Connector can fill in: write it as "HTTP_CONNECTOR_SECRET_TEST"`},
		{"lower-case bare name in Authorization", httpapi.RequestInput{URL: "https://x.test", Headers: headers(map[string]string{"Authorization": "http_connector_secret_test"})},
			`write it as "HTTP_CONNECTOR_SECRET_TEST"`},
		{"lower-case name in basic auth", httpapi.RequestInput{URL: "https://x.test", Headers: headers(map[string]string{"Authorization": "Basic bob:Http_Connector_Secret_test"})},
			`write it as "HTTP_CONNECTOR_SECRET_TEST"`},
		{"user and password in the URL", httpapi.RequestInput{URL: "https://bob:pw-never-shown@x.test/"},
			"has a user name or password in it"},
		{"user in the URL", httpapi.RequestInput{URL: "https://bob@x.test/"}, "has a user name or password in it"},
		{"prefix with no name", httpapi.RequestInput{URL: "https://x.test", QueryParams: query("key", SecretEnvPrefix)},
			`"HTTP_CONNECTOR_SECRET_" isn't a secret name the Outbound Connector can fill in`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Validate(tc.req)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// A response body that isn't valid UTF-8 can't be returned as the contract's string body: JSON
// would replace its invalid bytes with U+FFFD. It fails, not retried, saying the server received
// the request, with the status and headers but no body, as for a body over the size limit.
func TestRequest_NonTextResponseBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte{'P', 'K', 0x03, 0x04, 0xff, 0xfe, 0x00, 0x80})
	}))
	defer srv.Close()

	out, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
	require.Error(t, err, "got a %q body instead", out.Body)
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.True(t, ae.NonRetryable())
	require.Equal(t, srv.URL+" received the request and answered with status 200, but the response body isn't text (UTF-8), "+
		"so it can't be returned", ae.Message())
	var detail httpapi.RequestOutput
	require.NoError(t, ae.Details(&detail))
	require.Equal(t, int64(200), detail.StatusCode)
	require.Equal(t, []string{"application/octet-stream"}, detail.Headers.AdditionalProperties["Content-Type"])
	require.Empty(t, detail.Body)
}

// A non-2xx response whose body isn't text keeps its status's result, so a 429 or 503 is still
// retried, with the response but not its body.
func TestRequest_NonTextErrorBodyKeepsItsStatus(t *testing.T) {
	srv, _ := countingServer(t, http.StatusServiceUnavailable, string([]byte{0xff, 0xfe}))
	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
	ae := appErr(t, err)
	requireKind(t, kindRetry, ae)
	var detail httpapi.RequestOutput
	require.NoError(t, ae.Details(&detail))
	require.Equal(t, int64(503), detail.StatusCode)
	require.Empty(t, detail.Body)
}

// captureLogger keeps every log line, for tests of what is logged.
type captureLogger struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *captureLogger) log(msg string, keyvals ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = fmt.Fprintln(&l.b, append([]any{msg}, keyvals...)...)
}
func (l *captureLogger) Debug(msg string, keyvals ...any) { l.log(msg, keyvals...) }
func (l *captureLogger) Info(msg string, keyvals ...any)  { l.log(msg, keyvals...) }
func (l *captureLogger) Warn(msg string, keyvals ...any)  { l.log(msg, keyvals...) }
func (l *captureLogger) Error(msg string, keyvals ...any) { l.log(msg, keyvals...) }

func (l *captureLogger) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// The start of a body that isn't text is logged with secrets redacted, even one that crosses the
// point where the log cuts it off: redacting after the cut would leave the secret's first part.
func TestRequest_NonTextBodyLogRedactsSecretAcrossTheCut(t *testing.T) {
	const key = "s3cr3t-0123456789abcdef"
	t.Setenv(testSecretVar, key)
	body := "\xff" + strings.Repeat("a", logBodyBytes-16-1) + key // the key starts 16 bytes before the cut
	srv, _ := countingServer(t, http.StatusServiceUnavailable, body)

	var ts testsuite.WorkflowTestSuite
	logger := &captureLogger{}
	ts.SetLogger(logger)
	env := ts.NewTestActivityEnvironment()
	a := anySecretHost(newWithWindow(testWindow))
	env.RegisterActivity(a.Request)
	_, err := env.ExecuteActivity(a.Request, httpapi.RequestInput{URL: srv.URL, Headers: headers(map[string]string{"X-Key": testSecretVar})})
	require.Error(t, err)
	require.Contains(t, logger.String(), "Response body isn't text")
	require.NotContains(t, logger.String(), key[:8])
}

// A non-2xx response whose body can't be returned, because it is over the size limit or the
// connection closed while it was read, keeps its status's result, without the body: a 429 is
// rate limited, with its Retry-After and its key cached, and a 503 is retried. A 2xx over the limit
// still fails, not retried (TestRequest_ResponseSizeLimit).
func TestRequest_ErrorStatusWithUnreadableBody(t *testing.T) {
	oversized := func(status int) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "10")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, strings.Repeat("x", maxResponseBytes+1))
		}
	}
	interrupted := func(status int) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "10")
			w.Header().Set("Content-Length", "1000")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, "partial")
			w.(http.Flusher).Flush()
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}
	}
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		kind    failureKind
	}{
		{"oversized 429", oversized(http.StatusTooManyRequests), kindRateLimited},
		{"interrupted 429", interrupted(http.StatusTooManyRequests), kindRateLimited},
		{"oversized 503", oversized(http.StatusServiceUnavailable), kindRetry},
		{"interrupted 503", interrupted(http.StatusServiceUnavailable), kindRetry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			defer srv.Close()
			a := newWithWindow(testWindow)
			req := httpapi.RequestInput{URL: srv.URL}
			_, err := runRequest(t, a, req)
			ae := appErr(t, err)
			out := requireKind(t, tc.kind, ae)
			require.Empty(t, out.Body)
			if tc.kind == kindRateLimited {
				require.InDelta(t, 10*time.Second, ae.NextRetryDelay(), float64(time.Second))
				require.InDelta(t, 10*time.Second, a.lim.remaining(RateLimitKey(req), time.Now()), float64(time.Second))
			}
		})
	}
}
