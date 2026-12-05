# Errors, timeouts, and rate limiting

## Telling failures apart

The Outbound Connector uses Temporal's own error classification and no error types of its own. Every failure is a `temporal.ApplicationError` with an empty `Type()`. Callers find it with `errors.As` wherever in the error chain it appears, and tell failures apart by:

- **The `HandlerError` type**, for a request rejected when the operation starts: a `BAD_REQUEST` `nexus.HandlerError`, and no activity is created.
- **`NonRetryable()`**, for a failure that retrying won't change. A retryable failure is retried until shortly before the caller's operation times out (see [Timeouts](#timeouts)); the caller then gets the last failure, which `errors.As` finds whether it arrives on its own or as the cause of a `TimeoutError`.
- **The HTTP status in the error's detail.** Every error carries exactly one detail, a `RequestOutput`. With a response, it is the response (status code, status, headers, body), with secrets redacted. Without one, `statusCode` is 0: the request was never sent, or no response came back. When a response started but its body couldn't be used (over 2 MiB, not text, or it didn't finish arriving), `statusCode`, `status` and `headers` are set and `body` is empty; a non-2xx status is then retried or not as its row below says, so a 429 is still rate limited. `durationMillis` is set whenever the request was sent.

| Failure | Retried | `statusCode` in the detail |
|---|---|---|
| The request cannot be made: a bad URL, the caller's operation timeout too short for one attempt plus 10 seconds, a header name or value that is not valid HTTP, two header names that differ only in case (such as `X-Api-Key` and `x-api-key`, which are one header), a bad or missing API key variable, a host not in the allowed domains list, or a secret whose `_DOMAINS` list doesn't include the host. Never sent. Caught when the operation starts: a `BAD_REQUEST` handler error with this error as its cause. | No (`NonRetryable`) | 0 |
| A status that resending the same request will not change: any 4xx not listed below, 501, 505, 511, or a 3xx that was not followed (any redirect unless `HTTP_CONNECTOR_ALLOW_REDIRECTS` is true, a 304, a redirect from `https` to `http`, a redirect to a host not in the allowed domains list, or a redirect whose `Location` can't be parsed). | No (`NonRetryable`) | the status |
| A 2xx whose body is over 2 MiB or isn't text (UTF-8). Any other status keeps its own row, without the body. | No (`NonRetryable`) | the status, with no body |
| A TLS certificate that does not verify (expired, wrong host, or unknown authority). | No (`NonRetryable`) | 0 |
| 408, 409, 420, 421, 423, 424, 425, or any 5xx except 501, 505 and 511. | With backoff: 5 s, then three times longer each time, at most 5 minutes apart (5 s, 15 s, 45 s, 2 min 15 s, then every 5 min). | the status |
| The request timed out or failed on the network, or more than 10 redirects. | With backoff, as above | 0, or the last redirect's status |
| 429, or another request with the same rate-limit key already got a 429 within the current window, in which case the request was not sent. | After the window, or sooner if the 429's `Retry-After` asks for less: the error's `NextRetryDelay` | 429, or 0 when not sent |

### Branching on a failure in Go

```go
var resp httpapi.RequestOutput
err := c.ExecuteOperation(ctx, httpapi.HTTPService.Request, req, opts).Get(ctx, &resp)
var handlerErr *nexus.HandlerError
var appErr *temporal.ApplicationError
switch {
case err == nil:
    // a 2xx: resp is the response
case errors.As(err, &handlerErr) && handlerErr.Type == nexus.HandlerErrorTypeBadRequest:
    // rejected when the operation started; nothing was sent
case errors.As(err, &appErr):
    var out httpapi.RequestOutput
    _ = appErr.Details(&out) // always one RequestOutput
    switch {
    case out.StatusCode == 0:
        // no response: not sent, a network failure, a timeout, or a bad TLS certificate
    case appErr.NonRetryable():
        // a final answer, such as a 404: out.StatusCode, out.Body, out.Headers
    default:
        // retried until the operation's timeout ran out; out is the last response
    }
}
```

A request that does not match the contract (unknown field, unlisted method, missing `url`) fails before the operation runs. A Go caller using `generated/httpapi` gets a `PayloadValidationError` with the list of violations when encoding the input. A caller that sends raw JSON gets a `BAD_REQUEST` handler error `unable to decode: Payload validation failed`, which does not name the failing field.

## Timeouts

| Setting | Set by | Bounds | Default |
|---|---|---|---|
| `HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS` | the Outbound Connector | one attempt, at least 10 seconds; each HTTP request times out 5 seconds sooner | 60 |
| Nexus operation timeout | the caller | how long the caller waits; the Outbound Connector retries until 10 seconds before it | none |
| `HTTP_CONNECTOR_MAX_DURATION_MINUTES` | the Outbound Connector | the longest the Outbound Connector keeps retrying, regardless of the caller's timeout | 1500 (25 hours) |
| `HTTP_CONNECTOR_RATE_LIMIT_MINUTES` | the Outbound Connector | how long a 429 holds back requests with the same key | 5 minutes |

The caller's server sends the remaining operation time in the `operation-timeout` header (the smaller of the remaining `ScheduleToCloseTimeout` and `StartToCloseTimeout`). The Outbound Connector retries until 10 seconds before that value, so the last error reaches the caller before it gives up. If the header is absent or the remaining time exceeds `HTTP_CONNECTOR_MAX_DURATION_MINUTES`, the maximum applies.

A caller timeout that is too short for one attempt plus 10 seconds fails immediately, with a `BAD_REQUEST` handler error whose cause is a non-retryable `ApplicationError`:

```
invalid operation timeout: the caller's Nexus operation times out in 1m0s, which leaves no time
for an attempt: it needs at least one attempt (1m0s) plus 10s for the result to reach the caller;
give the operation a longer timeout (one attempt's time is HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS)
```

Cancelling a caller workflow cancels the Outbound Connector activity. Any attempt already in flight finishes, but no further attempts are made.

## Rate limiting

The Outbound Connector keeps an in-memory cache of rate-limited keys. The key for a request is its URL plus the identity of the caller: the names of the secret variables the request names (never their values), else `anon`.

- When an endpoint answers **429**, the key is cached for the rate-limit window and the request fails with a retryable error whose `NextRetryDelay` is the window. If the 429 has a `Retry-After` header (seconds or an HTTP date) asking for less time than the window, the key is cached for that long instead. A longer, zero, past or unreadable `Retry-After` is ignored.
- While a key is cached, every request with the same key fails **without being sent** (`statusCode` 0 in its detail), and retries when the key expires (`NextRetryDelay`).
- A **2xx** response clears the key.

The window is `HTTP_CONNECTOR_RATE_LIMIT_MINUTES` on the Outbound Connector (a whole number of minutes, at least 1, default 5).

However many callers are waiting, one Outbound Connector tries a rate-limited endpoint about once per window. The timing is not strict: when the window ends, all waiting requests retry at once; if the first 429 arrives before the others check, they wait another window.

The Outbound Connector does not schedule a retry that would start after the caller's operation timeout, so the window and the timeout together bound the number of attempts. With the default 25-hour maximum and a 5-minute window, an endpoint that keeps answering 429 is tried about every 5 minutes for 25 hours. With a 10-minute caller timeout, it is tried twice and fails after about 5 minutes.

## Known limitations

- **The rate-limit cache is in memory.** It is lost when the Outbound Connector restarts, and each Outbound Connector process has its own. A production deployment would use a shared store such as Redis with a TTL.
- **No early wake-up.** When a rate-limited key clears, waiting requests still wait until their next scheduled retry rather than waking immediately.
- **Text bodies only.** Bodies are JSON strings, so binary content would need base64 encoding.
- **Response size limit.** The whole response body is returned in the operation's result. A 2xx body over 2 MiB fails, not retried, with its status but no body; for any other status the body is dropped and the status handled as usual. A smaller body near Temporal's default payload limit (2 MB) may also fail to be returned.
- **Any URL, if the allowlist is disabled.** With `HTTP_CONNECTOR_ALLOWED_DOMAINS=DISABLE ALLOWLIST`, the Outbound Connector calls any `http` or `https` URL, including addresses on its own internal network. List the allowed domains instead in environments where that matters.
