# How it works

Architecture overview, package guide, the path of a request through the code, changing the contract, and writing connectors for APIs with non-standard HTTP status codes.

## Architecture

```
 namespace: http-testcaller              namespace: connectors
┌─────────────────────────┐   Nexus    ┌────────────────────────────────────┐
│ CallerWorkflow          │──────────▶ │ HTTPService.request                │
│  ExecuteOperation(      │ http-      │   └─ starts standalone activity    │
│   Request,              │ endpoint   │      Request ───▶ HTTP request     │
│   RequestInput)         │ ◀───────── │      (retries, rate-limit backoff) │
│  → RequestOutput        │ completion └────────────────────────────────────┘
└─────────────────────────┘  callback
```

There is no workflow on the Outbound Connector's side. The Nexus operation validates the request, then starts a **standalone activity** (`Request`) with `temporalnexus.StartActivity`. The server retries the activity on failure. When the activity finishes (success or permanent failure), the server completes the caller's Nexus operation through a completion callback (`activity.enableCallbacks`).

## Packages

| Package | Contents |
|---|---|
| `httpconnector/` | All connector logic. `settings.go`: `Connector` (the `connector.Connector` that `nexushost` runs: `Command`, `Settings`, every environment variable the connector reads with its help, default and check, and `New`) and `ConfigFrom`, which turns the loaded values into a `Config`. `http.go`: `Config`, `New`, `HTTPActivities` (the `connector.Instance`: `Register`, `Wait`, `Close`), the Nexus operation, `Send` (one HTTP attempt), the `Request` activity, `ApplyStatus`, status classification. `describe.go`: `Report` and `Describe`. `redact.go`: redacting secrets from responses and errors. `request.go`: building an `*http.Request`, filling in secrets, validation, the rate-limit key. `errors.go`: the errors (empty Type, NonRetryable or NextRetryDelay, one `RequestOutput` detail) and retry delays. `ratelimiter.go`: the in-memory rate-limit cache. `allowlist.go`: domain allow-list. `secretdomains.go`: each secret's `_DOMAINS` list, and the startup check that a secret holds no scheme. `redirect.go`: the redirect policy. `timeout.go`: the attempt timeout's constants and schedule-to-close, through `deadline`. |
| `httpconnector/httpcaller/` | The calling plugin for callers' workers (`Plugin(endpoint)`, on `nexus-connector-shared/callplugin`), `Endpoint`, and `Request`, the typed call from workflow code. See [Calling it with the plugin](calling-with-plugin.md). |
| `httpconnector/httpclient/` | The drop-in `*http.Client`: `ForWorkflow`, `ForActivity`, `New`. Each request becomes a `RequestInput` and the connector's operation; see [Calling it with the plugin](calling-with-plugin.md). |
| `cmd/outbound/` | The Outbound Connector's process: `main.go` is `nexushost.Main(httpconnector.Connector{})`. `nexushost` checks every setting (`NEXUS_TASK_QUEUE` and `TEMPORAL_*` are its own) and connects to Temporal, builds the connector once with `Connector.New`, logs the startup report, waits for the payload codec, then runs a worker on `NEXUS_TASK_QUEUE` with `Register`. |
| `configui/` | The setup page (`make configui`): `connector.go` lists the Outbound Connector and its checks; the page itself is in `nexus-connector-shared/configui`. It shows `nexushost.Program(httpconnector.Connector{})`, tests values without changing any environment, and lists the `export` lines. Not part of the Outbound Connector. `configui/gendocs` writes `docs/setup.md`'s tables (`make docs`). |
| `generated/httpapi/` | Go types for the contract, generated from `http.nexusrpc.yaml` with [nexgen](https://github.com/temporalio/nexgen). Do not edit directly. |
| `version/` | `Version`, the release version; the release workflows tag a release `v<Version>` (see [Releasing](../RELEASING.md)). |
| `testcaller/` | Test only: `CallerWorkflow` (Nexus directly), `DemoWorkflow` (the three ways), their worker (`worker/`, with the calling plugin), a starter (`starter/`), and the end-to-end tests. |
| `nexus-connector-shared/` | Code every Go connector shares, the same in every Go connector repo; see its [README](../nexus-connector-shared/README.md). `settings` (declaring and reading environment variables, such as each secret with its `_DOMAINS` list; the only code that reads the environment), `temporalclient` (the Temporal client options), `codec` ([encryption](encryption.md)), `startup` (how the program starts), `report` (the startup report), `connector` (the contract between a connector and its host), `nexushost` (runs a connector as the Outbound Connector), `callplugin` (the calling plugin under `httpcaller`), `deadline` (the Outbound Connector's time limit), `nexussend` (for Inbound Connectors; unused here), `configui` (the setup page), and test helpers with the demo codec (`test/encryption`). |

At the top level, `http.nexusrpc.yaml` is the contract and `endpoint-description.md` is the endpoint description shown in the Temporal UI.

## Path of a request

1. **Registration.** `cmd/outbound` runs `nexushost.Main`, which loads every variable through `nexushost.Program(httpconnector.Connector{})` (`NEXUS_TASK_QUEUE`, `HTTP_CONNECTOR_ALLOWED_DOMAINS`, `HTTP_CONNECTOR_RATE_LIMIT_MINUTES`, `HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS`, `HTTP_CONNECTOR_MAX_DURATION_MINUTES`, `HTTP_CONNECTOR_ALLOW_REDIRECTS`, and each secret's `_DOMAINS` list), which fails on a secret without a list, a list without a secret, a secret that starts with `Bearer ` or `Basic ` or looks like `<scheme> <key>`, a secret whose name has anything but `A-Z`, `0-9` and `_` after the prefix, or on an invalid value or an unset `NEXUS_TASK_QUEUE` or `HTTP_CONNECTOR_ALLOWED_DOMAINS`, and dials Temporal (an unset namespace fails too: neither has a default), reporting every failure from both before exiting. It then creates one `HTTPActivities` value (which owns the rate-limit cache) with `Connector.New` (`httpconnector.New(ConfigFrom(vals), env)`), a worker on the `NEXUS_TASK_QUEUE` task queue, and calls the value's `Register` with the worker, which registers the `HTTPService` Nexus service and its `Request` activity with that one value, so every call on the worker shares one cache. The startup report comes from the same value.

2. **Decoding.** The caller's request arrives through the endpoint. The generated `UnmarshalJSON` decodes it into a `RequestInput`, rejecting anything the contract does not allow.

3. **The operation starts an activity.** The `request` operation does no HTTP work. It builds the request without sending it (as `Validate` does), then calls `CheckDomain` (checks the host against the allow list), `CheckSecretDomains` (checks the host against the `_DOMAINS` list of each secret the request names), and `ScheduleToClose` (calculates how long the call may take from the `operation-timeout` header). Any failure returns a `BAD_REQUEST` handler error whose cause is a non-retryable `ApplicationError` (`InvalidRequestError`) with an empty `RequestOutput` detail. Otherwise it starts `Request` as a standalone activity with `temporalnexus.StartActivity`, using activity options: ID `http-<Nexus request ID>` (so a retried Nexus start reaches the same activity), `StartToCloseTimeout` from `HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS` (60 seconds by default), `ScheduleToCloseTimeout` from `ScheduleToClose`, and no attempt limit. The operation returns immediately.

4. **Each attempt.** The server runs `Request` once per attempt. `Request` is just `Send`, which makes one attempt and needs no Temporal context. It:
   - builds the request (`build`): `parseURL`, `setQuery` (query parameters, each secret name in a value replaced with the secret), then the `*http.Request` and `setHeaders` (headers, through `fillHeader`: each secret name replaced in place, `Bearer ` added to an `Authorization` that is only a name, `Basic user:NAME` encoded; then header validation). A name in a header or query parameter value that has the prefix in any letter case but isn't upper case (`CheckSecretNames`), such as `http_connector_secret_x`, is refused, not sent as text. The URL and body are never searched. A failure here is non-retryable (`InvalidRequestError`).
   - checks the host against the allow list and each named secret's `_DOMAINS` list again, so a library caller that skips the operation (such as nexus-connector-openapi) gets the same checks. A failure is non-retryable (`InvalidRequestError`).
   - checks the rate-limit cache for the request's key. If cached, fails without sending, with `NextRetryDelay` set to the rest of the window.
   - sends the request with an `http.Client` whose timeout is 5 seconds less than the attempt timeout and whose `checkRedirect` follows no redirect unless `HTTP_CONNECTOR_ALLOW_REDIRECTS` is true; then it refuses `https` → `http` redirects and, with the allow list set, redirects to any other host, never sends `Referer`, and drops the headers filled from secrets once a redirect leaves the original site. A transport error is retryable (message passed through `redact`), except a TLS certificate failure or a redirect off the allow list, which are non-retryable; its detail is a `RequestOutput` with `statusCode` 0, or the redirect's status and headers when the client stopped at one.
   - reads up to 2 MiB of body and passes the response through `redactResponse`. A body that isn't text (UTF-8) isn't returned: a 2xx fails, non-retryably, saying the server received the request; any other status keeps its own result, without the body. Either way the log gets the URL, status, `Content-Type`, length and the first 256 bytes, escaped and redacted.
   - returns the response for a 2xx, clearing the rate-limit key. Otherwise `categorizeError` picks how it is retried: a 429 marks the key in the cache and sets `NextRetryDelay`, a final status is non-retryable, and the rest retry with the policy's backoff. The error has an empty Type and carries the response as its one detail.

5. **Retries.** The activity has no retry loop; the server retries it. Retryable errors and attempt timeouts wait the retry policy's backoff: 5 s, then three times longer each attempt, at most 5 minutes apart. Rate-limited errors set their own delay with `NextRetryDelay` (`rateLimitedError` in `errors.go`): the rest of the window, or a 429's `Retry-After` if shorter. The policy counts every attempt, so a retryable error after a few rate-limited attempts waits the full 5 minutes.

6. **Completion.** When the activity succeeds or fails permanently, the server completes the caller's Nexus operation through the completion callback.

## Changing the contract

Edit `http.nexusrpc.yaml`, then run `make generate` and commit the regenerated `generated/httpapi`. CI fails if the generated code is out of date.

```bash
make generate
```

The service's and operation's `fqn` values are the names callers use on the wire (`HTTPService` and `request`). Keep them: without them, nexgen would derive `Request` and existing callers would stop working.

## APIs that don't follow the standard

The Outbound Connector decides what to do from the HTTP status code alone. Most APIs follow the standard (a 429 is a rate limit, a 503 is worth retrying, a 404 is not), but some answer `200 OK` and put the real outcome — an error or a rate limit — in the body.

A connector for such an API is a thin shell that uses the HTTP connector's code as a library. The shell has its own Nexus service and operation, its activities call `Send` (or `Request`, which is the same) as a function inside their own activity (not a cross-service Nexus hop), and after each response they inspect the body:

```go
resp, err := a.Send(ctx, req)
if err == nil && bodySaysRateLimited(resp) {
    return nil, a.ApplyStatus(ctx, req, http.StatusTooManyRequests, resp)
}
```

`ApplyStatus` is what `Send` itself does with every response, and works in any context: it marks or clears the rate-limit key, sets the retry delay, and returns the error. So the remapped response is handled exactly as if the endpoint had sent that status. The error message says both (`returned status 200, treated as 429`). The returned error must be returned from the activity unchanged — it carries the retry delay.

Everything a shell needs is exported: `New` (creates the activities and rate-limit cache), `Send`, `Request`, `ApplyStatus`, `Validate`, `CheckDomain`, `ScheduleToClose`, and `ActivityOptions`. The [nexus-connector-openapi](https://github.com/Evanthx/nexus-connector-openapi) project is a generated shell of this kind: it generates a typed Nexus service from an OpenAPI spec, with one activity per API operation, each calling `Request` in-process.

This approach works only for in-process callers. A workflow calling this Outbound Connector's Nexus operation from another namespace cannot reach the Outbound Connector's internal rate-limit cache.
