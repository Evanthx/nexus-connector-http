package httpconnector

import (
	"time"

	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"go.temporal.io/sdk/temporal"
)

// Every failure the Outbound Connector returns is an ApplicationError with an empty Type, told
// apart only by Temporal's own classification:
//
//   - NonRetryable: the request can't be made, or the endpoint's answer won't change if it is sent
//     again (most 4xx, 501, 505, 511, a 3xx that wasn't followed, a body over maxResponseBytes, a
//     2xx whose body isn't text, a TLS certificate that doesn't verify). Not retried.
//   - Retryable, with NextRetryDelay: the endpoint returned 429, or another call for the same
//     rate-limit key did within the rate-limit window (RateLimitMinutesEnvVar). Retried once the
//     window is up, or after a 429's shorter Retry-After.
//   - Retryable, without NextRetryDelay: 408, 409, 420, 421, 423, 424, 425, any other 5xx, or a
//     network failure or timeout. Retried with the retry policy's backoff.
//
// Each carries exactly one detail, an httpapi.RequestOutput: the response, redacted, when there is
// one; otherwise a RequestOutput with StatusCode 0 and whatever is known (how long the request
// took, and the status and headers when a response started but couldn't be used, such as a body
// over maxResponseBytes or one that isn't text).

// failureKind is how a failed attempt is retried.
type failureKind int

const (
	// kindFinal is not retried: NonRetryable.
	kindFinal failureKind = iota
	// kindRetry is retried with the retry policy's backoff.
	kindRetry
	// kindRateLimited is retried after NextRetryDelay: the rest of the rate-limit window, or a
	// 429's shorter Retry-After.
	kindRateLimited
)

// InvalidRequestError is the non-retryable error for a request that can't be made, so it was
// never sent. Its detail is an empty RequestOutput.
func InvalidRequestError(err error) error {
	return finalError(err.Error(), httpapi.RequestOutput{})
}

// Retry delays. Retryable errors without NextRetryDelay leave the delay to the activity's retry
// policy (see ActivityOptions): 5s, then three times longer each attempt, at most 5m apart.
// Rate-limited errors set their own with NextRetryDelay: the rest of the rate-limit window, or a
// 429's shorter Retry-After (see retryAfter). The policy counts every attempt, rate-limited ones
// too, so a retryable error after a few rate-limited attempts waits the full 5m: after a 429, that
// is welcome.

// finalError is a non-retryable error with out as its detail.
func finalError(msg string, out httpapi.RequestOutput) error {
	return temporal.NewApplicationErrorWithOptions(msg, "", temporal.ApplicationErrorOptions{
		NonRetryable: true,
		Details:      []any{out},
	})
}

// rateLimitedError is a retryable error whose next attempt waits for wait instead of the retry
// policy's backoff, with out as its detail.
func rateLimitedError(msg string, wait time.Duration, out httpapi.RequestOutput) error {
	return temporal.NewApplicationErrorWithOptions(msg, "", temporal.ApplicationErrorOptions{
		NextRetryDelay: wait,
		Details:        []any{out},
	})
}

// retryableError is a retryable error, retried with the retry policy's backoff, with out as its
// detail.
func retryableError(msg string, out httpapi.RequestOutput) error {
	return temporal.NewApplicationErrorWithOptions(msg, "", temporal.ApplicationErrorOptions{
		Details: []any{out},
	})
}
