// Package httpconnector is the HTTP connector: a Nexus service whose one operation, request,
// makes an HTTP request. Send is the request itself, with no Temporal context needed. The
// operation runs it as a standalone activity, Request, which the operation starts and completes
// with. There is no handler workflow.
package httpconnector

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/connector"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
)

// HTTPActivities is the HTTP connector's calls, Send and the Request activity that runs it, plus
// the rate-limit cache they share: the connector, configured (a connector.Instance). Register one
// instance per worker, so every call on that worker shares the cache.
type HTTPActivities struct {
	lim            *limiter
	domains        []string      // allowed domains; nil allows any host (DisableAllowlist)
	allowRedirects bool          // whether redirects are followed
	maxTotal       time.Duration // the longest a call may take in all
	attemptTimeout time.Duration // the longest one attempt may take; each request gets requestMargin less
	// secretDomains maps each secret variable to the domains it may be sent to (SecretDomainsSuffix);
	// a nil list allows any allowed host. A variable not in it isn't sent anywhere.
	secretDomains map[string][]string
	// env is where secrets are read from when a request names one.
	env settings.Env
}

// Config is the HTTP connector's configuration. ConfigFrom reads it from the environment variables
// named here (see Connector.Settings), checking each.
type Config struct {
	// AllowedDomains are the hosts requests may go to, each with its subdomains
	// (AllowedDomainsEnvVar), lower case; nil allows any host (DisableAllowlist).
	AllowedDomains []string
	// AllowRedirects is whether redirects are followed (AllowRedirectsEnvVar; see checkRedirect).
	AllowRedirects bool
	// AttemptTimeout is the longest one attempt may take (AttemptTimeoutEnvVar), at least
	// MinAttemptTimeout.
	AttemptTimeout time.Duration
	// RateLimitWindow is how long a key stays rate-limited after a 429 (RateLimitMinutesEnvVar).
	RateLimitWindow time.Duration
	// MaxDuration is the longest a call may take in all (MaxDurationEnvVar).
	MaxDuration time.Duration
	// SecretDomains maps each secret variable to the domains it may be sent to, from its
	// SecretDomainsSuffix variable (see ReadSecretDomains); nil allows any allowed host.
	SecretDomains map[string][]string
}

// New returns HTTPActivities with cfg and an empty rate-limit cache. Requests' secrets are read
// from env when a request names one.
func New(cfg Config, env settings.Env) *HTTPActivities {
	return &HTTPActivities{
		lim:            newLimiter(cfg.RateLimitWindow),
		domains:        cfg.AllowedDomains,
		allowRedirects: cfg.AllowRedirects,
		maxTotal:       cfg.MaxDuration,
		attemptTimeout: cfg.AttemptTimeout,
		secretDomains:  cfg.SecretDomains,
		env:            env,
	}
}

var _ connector.Instance = (*HTTPActivities)(nil)

// Register registers the HTTPService Nexus service and the Request activity on w. Everything uses
// a, so every call on the worker shares one rate-limit cache.
//
// The request operation rejects a request that can't be made, whose host isn't an allowed
// domain (see CheckDomain), that names a secret its host may not be sent (see CheckSecretDomains),
// or for which the caller's Nexus operation has too little time left
// (see ScheduleToClose), with a BadRequest handler error, without starting an activity; otherwise
// it starts Request as a standalone activity that ends shortly before the operation times out.
// The activity ID comes from the Nexus request ID, so a retried start of the same operation
// reaches the same activity.
func (a *HTTPActivities) Register(w worker.Registry) {
	svc := nexus.NewService(httpapi.HTTPService.ServiceName)
	op := temporalnexus.MustNewTemporalOperation(temporalnexus.TemporalOperationOptions[httpapi.RequestInput, httpapi.RequestOutput]{
		Name: httpapi.HTTPService.Request.Name(),
		Start: func(
			ctx context.Context,
			nc temporalnexus.NexusClient,
			req httpapi.RequestInput,
			opts temporalnexus.StartTemporalOperationOptions,
		) (temporalnexus.TemporalOperationResult[httpapi.RequestOutput], error) {
			_, err := build(ctx, a.env, req)
			if err == nil {
				err = a.CheckDomain(req.URL)
			}
			if err == nil {
				err = a.CheckSecretDomains(req)
			}
			var total time.Duration
			if err == nil {
				total, err = a.ScheduleToClose(opts.Header.Get(nexus.HeaderOperationTimeout))
			}
			if err != nil {
				return temporalnexus.TemporalOperationResult[httpapi.RequestOutput]{}, &nexus.HandlerError{
					Type:  nexus.HandlerErrorTypeBadRequest,
					Cause: InvalidRequestError(err),
				}
			}
			return temporalnexus.StartActivity(ctx, nc, a.ActivityOptions("http-"+opts.RequestID, total), a.Request, req)
		},
	})
	svc.MustRegister(op)
	w.RegisterNexusService(svc)
	w.RegisterActivityWithOptions(a.Request, activity.RegisterOptions{})
}

// Wait returns nil at once: the HTTP connector has nothing to wait for before it serves.
func (a *HTTPActivities) Wait(context.Context) error { return nil }

// Close does nothing: the HTTP connector holds nothing open between requests.
func (a *HTTPActivities) Close() error { return nil }

// The retry policy backs off from backoffInitial, three times longer each attempt, up to
// backoffMax: 5s, 15s, 45s, 2m15s, then every 5m. A failing endpoint is rarely helped by being
// called more often.
const (
	backoffInitial     = 5 * time.Second
	backoffCoefficient = 3.0
	backoffMax         = 5 * time.Minute
)

// maxResponseBytes is the largest response body Request reads. A larger one couldn't be
// returned within Temporal's payload size limit (2 MB by default) anyway.
const maxResponseBytes = 2 << 20

// logBodyBytes is how much of a response body that can't be returned is logged: the first bytes of
// it quoted, with secrets redacted.
const logBodyBytes = 256

// maxRedirects is how many redirects a request follows, as http.Client does by default.
const maxRedirects = 10

// ActivityOptions are the options for starting Request as a standalone activity with the
// given ID. Retryable errors and attempt timeouts retry with the policy's backoff; rate-limited
// errors after the rest of the rate-limit window, or a 429's shorter Retry-After, which they set
// themselves with NextRetryDelay (see rateLimitedError).
// scheduleToClose, from ScheduleToClose, bounds the whole call, including every retry and
// rate-limit wait.
func (a *HTTPActivities) ActivityOptions(id string, scheduleToClose time.Duration) client.StartActivityOptions {
	return client.StartActivityOptions{
		ID:                     id,
		StartToCloseTimeout:    a.attemptTimeout,
		ScheduleToCloseTimeout: scheduleToClose,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    backoffInitial,
			BackoffCoefficient: backoffCoefficient,
			MaximumInterval:    backoffMax,
		},
	}
}

// categorizeError maps a non-2xx status code to how it is retried: kindRateLimited for 429,
// kindRetry if sending the same request again could get a different answer, kindFinal if it can't.
func categorizeError(status int) failureKind {
	switch status {
	case http.StatusTooManyRequests:
		return kindRateLimited
	case http.StatusRequestTimeout, http.StatusConflict,
		420, // Enhance Your Calm: a rate limit some servers send instead of 429
		http.StatusMisdirectedRequest, http.StatusLocked, http.StatusFailedDependency, http.StatusTooEarly:
		return kindRetry
	case http.StatusNotImplemented, http.StatusHTTPVersionNotSupported, http.StatusNetworkAuthenticationRequired:
		return kindFinal
	}
	if status >= 500 && status < 600 {
		return kindRetry
	}
	// Every other 4xx, a 3xx the client didn't follow, and any other status.
	return kindFinal
}

// Request is the activity behind the request operation: Send, once per activity
// attempt. The activity's retry policy and the errors' NextRetryDelay do the retrying.
func (a *HTTPActivities) Request(ctx context.Context, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
	return a.Send(ctx, req)
}

// Send makes one HTTP attempt. It needs no Temporal context: an activity (Request) or a library
// caller can run it. Its errors are ApplicationErrors with an empty Type, whose NonRetryable and
// NextRetryDelay say how to retry, and whose one detail is a RequestOutput (see errors.go); an
// activity returns them as they are.
//
//   - A request that can't be made, whose host isn't an allowed domain, or that names a secret
//     its host may not be sent, fails non-retryably (InvalidRequestError), without being sent.
//   - If another call for the same rate-limit key got a 429 within the last window, it fails
//     without being sent, and the next attempt waits for the rest of the window (NextRetryDelay).
//   - Otherwise it is sent, and the response's status decides the result (see ApplyStatus). 2xx
//     returns the response and clears the key. 429 marks the key and fails with NextRetryDelay.
//     Other statuses fail retryably or not (see categorizeError), with the response as the
//     error's detail.
func (a *HTTPActivities) Send(ctx context.Context, req httpapi.RequestInput) (httpapi.RequestOutput, error) {
	logger := loggerFor(ctx)

	httpReq, err := build(ctx, a.env, req)
	if err == nil {
		err = a.CheckDomain(req.URL)
	}
	if err == nil {
		err = a.CheckSecretDomains(req)
	}
	if err != nil {
		return httpapi.RequestOutput{}, InvalidRequestError(err)
	}

	key := RateLimitKey(req)
	if wait := a.lim.remaining(key, time.Now()); wait > 0 {
		logger.Warn("Rate limited by an earlier 429, not sending", "key", key, "retryIn", wait.String())
		return httpapi.RequestOutput{}, rateLimitedError(fmt.Sprintf("rate limited (cached) for %s", key), wait, httpapi.RequestOutput{})
	}

	secrets := secrets(a.env, req)
	start := time.Now()
	guard := &locationGuard{base: http.DefaultTransport}
	resp, err := (&http.Client{Timeout: a.requestTimeout(), CheckRedirect: a.checkRedirect(secretHeaders(req)), Transport: guard}).Do(httpReq)
	guard.restore(resp)
	if err != nil {
		// A *url.Error repeats the URL sent, which can have the API key in its query; req.URL can't.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		// What is known without a usable response: how long it took and, when the client stopped at
		// a redirect (which it returns with its body closed), the redirect's status and headers, so
		// the caller can see the Location it pointed to.
		out := httpapi.RequestOutput{DurationMillis: time.Since(start).Milliseconds()}
		if resp != nil {
			out.StatusCode = int64(resp.StatusCode)
			out.Status = resp.Status
			out.Headers = httpapi.RequestOutputHeaders{AdditionalProperties: resp.Header}
			redactResponse(&out, secrets)
		}
		// A redirect away from the allowed domains won't be allowed on the next attempt either.
		var notAllowed *redirectNotAllowedError
		if errors.As(err, &notAllowed) {
			return httpapi.RequestOutput{}, finalError(redact(fmt.Sprintf("%s %v", req.URL, err), secrets), out)
		}
		if timedOut(err, start, a.requestTimeout()) {
			msg := fmt.Sprintf("calling %s: no response within %s", req.URL, a.requestTimeout())
			return httpapi.RequestOutput{}, retryableError(msg, out)
		}
		// The rest can still hold a secret the server echoed, such as in a redirect's Location.
		msg := redact(fmt.Sprintf("calling %s: %v", req.URL, err), secrets)
		// A certificate that doesn't verify won't on the next attempt either.
		var certErr *tls.CertificateVerificationError
		if errors.As(err, &certErr) {
			return httpapi.RequestOutput{}, finalError(msg, out)
		}
		return httpapi.RequestOutput{}, retryableError(msg, out)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	// The response without its body, for an error that can't return the body.
	out := httpapi.RequestOutput{
		StatusCode:     int64(resp.StatusCode),
		Status:         resp.Status,
		Headers:        httpapi.RequestOutputHeaders{AdditionalProperties: resp.Header},
		DurationMillis: time.Since(start).Milliseconds(),
	}
	redactResponse(&out, secrets)

	usable, err := checkBody(logger, req.URL, resp, body, err, start, a.requestTimeout(), secrets, out)
	if err != nil {
		return httpapi.RequestOutput{}, err
	}
	if usable {
		out.Body = redact(string(body), secrets)
	}
	if err := a.ApplyStatus(ctx, req, resp.StatusCode, out); err != nil {
		return httpapi.RequestOutput{}, err
	}
	return out, nil
}

// ApplyStatus makes out, a response Send returned for req, count as if the endpoint had
// answered with status. It is what Send itself does with every response, exported for code that
// calls Send (or Request) and finds the real answer in the body, such as a 200 whose body
// says the caller is rate limited:
//
//	resp, err := a.Send(ctx, req)
//	if err == nil && bodySaysRateLimited(resp) {
//		return nil, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, resp)
//	}
//
// For a 2xx it clears req's rate-limit key and returns nil. Otherwise it returns the error the
// activity must return, with an empty Type and out as its one detail, by how the status is retried
// (see categorizeError):
//
//   - 429: marks req's rate-limit key, so every call on this worker with the same key waits out
//     the window without being sent, and the next attempt waits the window too (NextRetryDelay). A
//     Retry-After header in out shorter than the window is the wait instead (see retryAfter).
//   - Retryable: the next attempt waits the retry policy's backoff.
//   - Final: NonRetryable, not retried.
//
// ctx is the caller's context: an activity's, a Nexus handler's, or any other. out should be Send's
// response, which is already redacted; ApplyStatus doesn't redact it again.
func (a *HTTPActivities) ApplyStatus(ctx context.Context, req httpapi.RequestInput, status int, out httpapi.RequestOutput) error {
	key := RateLimitKey(req)
	if status >= 200 && status < 300 {
		a.lim.clear(key)
		return nil
	}

	msg := fmt.Sprintf("%s returned status %d", req.URL, status)
	if int64(status) != out.StatusCode {
		msg = fmt.Sprintf("%s returned status %d, treated as %d", req.URL, out.StatusCode, status)
	}
	switch categorizeError(status) {
	case kindRateLimited:
		// Every call on this worker with the same key now waits as long as this one.
		now := time.Now()
		wait := retryAfter(out, now, a.lim.ttl)
		a.lim.mark(key, now, wait)
		loggerFor(ctx).Warn("Rate limited", "status", status, "key", key, "retryIn", wait.String())
		return rateLimitedError(msg, wait, out)
	case kindRetry:
		return retryableError(msg, out)
	default:
		return finalError(msg, out)
	}
}

// timedOut reports whether err is the request, started at start, running out its timeout. Other
// timeouts, such as the transport's 30-second dial timeout, keep Go's own message.
func timedOut(err error, start time.Time, timeout time.Duration) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout() && time.Since(start) >= timeout
}

// loggerFor is the logger for a call running with ctx: the activity's or the Nexus operation's,
// with their tags, or else slog's default.
func loggerFor(ctx context.Context) log.Logger {
	switch {
	case activity.IsActivity(ctx):
		return activity.GetLogger(ctx)
	case temporalnexus.IsNexusOperation(ctx):
		return temporalnexus.GetLogger(ctx)
	}
	return log.NewStructuredLogger(slog.Default())
}

// checkBody reports whether resp's body, read as body with readErr, can be returned. A body that
// can't (unreadable, over the limit, or not text) fails a 2xx with an error, using out, the
// response without its body. Any other status keeps its own result (see ApplyStatus), with the
// response but not its body, so a 429 is still rate limited, with its Retry-After, and a 503
// retried: checkBody then returns false and no error.
func checkBody(logger log.Logger, target string, resp *http.Response, body []byte, readErr error, start time.Time, timeout time.Duration,
	secrets []string, out httpapi.RequestOutput) (bool, error) {
	success := resp.StatusCode >= 200 && resp.StatusCode < 300
	if readErr != nil {
		if success {
			if timedOut(readErr, start, timeout) {
				msg := fmt.Sprintf("reading the response from %s: not finished within %s", target, timeout)
				return false, retryableError(msg, out)
			}
			msg := redact(fmt.Sprintf("reading the response from %s: %v", target, readErr), secrets)
			return false, retryableError(msg, out)
		}
		logger.Warn("Couldn't read the response body, so it isn't returned", "target", redact(target, secrets),
			"status", resp.StatusCode, "error", redact(readErr.Error(), secrets))
		return false, nil
	}
	if len(body) > maxResponseBytes {
		if success {
			msg := fmt.Sprintf("%s returned status %d, but its body is over the Outbound Connector's %d MiB limit, so the response isn't returned",
				target, resp.StatusCode, maxResponseBytes>>20)
			return false, finalError(msg, out)
		}
		logger.Warn("Response body is over the size limit, so it isn't returned", "target", redact(target, secrets),
			"status", resp.StatusCode, "limitMiB", maxResponseBytes>>20)
		return false, nil
	}

	// The contract's body is a string, so it must be text: JSON would silently replace invalid bytes
	// with U+FFFD. A 2xx with such a body fails, not retried, saying the request was received:
	// sending it again would repeat whatever it did.
	if !utf8.Valid(body) {
		// Redact before cutting: a secret that crosses the cut would no longer match.
		bodyStart := redact(strconv.Quote(string(body)), secrets)
		bodyStart = bodyStart[:min(len(bodyStart), logBodyBytes)]
		logger.Warn("Response body isn't text (UTF-8), so it isn't returned", "target", redact(target, secrets),
			"status", resp.StatusCode, "contentType", resp.Header.Get("Content-Type"), "bodyBytes", len(body),
			"bodyStart", bodyStart)
		if success {
			msg := fmt.Sprintf("%s received the request and answered with status %d, but the response body isn't text (UTF-8), so it can't be returned",
				target, resp.StatusCode)
			return false, finalError(msg, out)
		}
		return false, nil
	}
	return true, nil
}
