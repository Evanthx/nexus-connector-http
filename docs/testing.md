# Testing

Running the test workflow end to end, and running the unit and integration test suites.

## Test workflow

The `testcaller/` directory holds `CallerWorkflow`, which runs in the `http-testcaller` namespace and calls the Outbound Connector through the Nexus endpoint, the way a real caller would, and `DemoWorkflow`, which makes one request each way a Go workflow can: the calling plugin (`httpcaller.Request`), the drop-in `http.Client` (`httpclient.ForWorkflow`) and Nexus directly. The worker has the calling plugin. Complete [Setup](setup.md) first (all three steps).

### 1. Start the test caller's worker

In a new terminal:

```bash
go run ./testcaller/worker
```

### 2. Make a request

```bash
go run ./testcaller/starter
```

This starts `CallerWorkflow` with a GET to `https://httpbin.org/get`, adding the query parameter `source=temporal-nexus` and the header `X-Demo-Header: nexus-connector-http`. httpbin echoes both back:

```
2026/10/16 16:35:58 Started workflow http-testcaller-20261016163558
2026/10/16 16:35:59 Response: 200 OK (664 ms)
{
  "args": {
    "source": "temporal-nexus"
  },
  "headers": {
    ...
    "X-Demo-Header": "nexus-connector-http"
  },
  ...
  "url": "https://httpbin.org/get?source=temporal-nexus"
}
```

A failed request prints whether it was retried and the HTTP status from its detail (0 when there was no response), such as `Request failed (not retried, status 404): https://httpbin.org/status/404 returned status 404`.

Starter flags choose a different request:

| Flag | Default | Meaning |
|---|---|---|
| `-url` | `https://httpbin.org/get` | URL to request |
| `-method` | `GET` | HTTP method |
| `-body` | (none) | Request body |
| `-timeout` | (none) | Nexus operation timeout, e.g. `10m`; the Outbound Connector retries until shortly before it. |
| `-demo` | `false` | Run `DemoWorkflow` instead: GET `-url` three ways and print what each got. |

```bash
go run ./testcaller/starter -url https://httpbin.org/post -method POST -body '{"hello":"world"}'
go run ./testcaller/starter -demo   # the calling plugin, the drop-in http.Client, Nexus directly
```

You can also start the workflow directly from the CLI. Its inputs are a `RequestInput` as JSON and the Nexus operation timeout in nanoseconds (0 for none):

```bash
temporal workflow start \
  --namespace http-testcaller \
  --task-queue http-testcaller \
  --type CallerWorkflow \
  --workflow-id my-request \
  --input '{"url":"https://httpbin.org/post","method":"POST","headers":{"Content-Type":"application/json"},"body":"{\"hello\":\"world\"}"}' \
  --input 0

temporal workflow result --namespace http-testcaller --workflow-id my-request
```

### 3. See each kind of failure

| Command | What happens |
|---|---|
| `go run ./testcaller/starter -url https://httpbin.org/status/404` | Fails at once, not retried, with status 404. |
| `go run ./testcaller/starter -url ftp://example.com` | Fails at once, not retried, with status 0: a `BAD_REQUEST` handler error. No activity is started. |
| `go run ./testcaller/starter -url https://httpbin.org/status/503 -timeout 10m` | Retried with backoff until 10 seconds before the 10 minutes are up, then fails with the last 503. Without the flag it would retry for up to 25 hours. |
| `go run ./testcaller/starter -url https://httpbin.org/status/429 -timeout 10m` | Retried after the rate-limit window (5 minutes by default), then fails with the last 429 once another window wouldn't fit in the 10 minutes — after about 5 minutes. |

While a request is being retried you can inspect it as a standalone activity in the Outbound Connector's namespace (its `TEMPORAL_NAMESPACE`, `connectors` in [Setup](setup.md)):

```bash
temporal activity list --namespace connectors
temporal activity describe --namespace connectors --activity-id <activity ID from the list>
```

`describe` shows the attempt number, the last failure with whether it is retryable and its HTTP response, and when the next attempt is scheduled.

## Run it encrypted

To run the same test workflow with every payload encrypted, see
[Encryption: try it in the demo](encryption.md#try-it-in-the-demo).

## Test suites

```bash
make test                                                    # all tests with the race detector
go test -short ./...                                         # skip the end-to-end test
make ci                                                      # vet, workflowcheck, lint, and tests (as CI does)
go test ./httpconnector -run TestRequest_429CachesKey -v # single test
```

The test suites are:

- **`httpconnector/`** runs `Request` in the SDK's activity test environment against local `httptest` servers. It covers GET and POST responses, status classification, retry delays, timeouts, the rate-limit cache, the secrets rule (in place, Bearer, Basic, never the URL or body), redirects, redaction, bodies that aren't text, and input validation. `settings_test.go` checks every environment variable's parsing and defaults, the startup check on secrets holding a scheme, and that `ConfigFrom` reads only the environment it is given.
- **`httpconnector/httpclient/`** checks the drop-in client's conversion of a request, its refusal of a body that isn't text or an `Authorization` that doesn't name a secret (before anything starts), and how results become responses or errors.

- **`testcaller/e2e_test.go`** starts a dev server with the `temporal` CLI, creates both namespaces and the endpoint, runs the Outbound Connector and the test caller in-process, and makes requests across the namespaces: a successful request, a 503 retried after 5 s, retries stopping before the caller's timeout, a non-retryable 404 with its response in the error details, a caller timeout too short for one attempt rejected at start, an invalid request, a domain not in the allowed list, a response body that isn't text, and the secrets rule (Bearer added, a name replaced in a header and a query parameter, Basic). `TestEndToEnd_CallingForms` runs `DemoWorkflow` (the plugin, the drop-in client and Nexus directly) and replays its history with `worker.NewWorkflowReplayer` to prove the drop-in is replay-safe, calls `httpclient.ForActivity` from an activity whose retry rejoins its first attempt's operations (a counting server shows each request sent once), and calls `httpclient.New` from plain Go. The dev server runs with `nexusoperation.enableStandalone=true` for the last two. `TestEndToEnd_EncryptedRequest` runs the Outbound Connector with a codec server and the test caller with the demo codec, and checks that the Nexus operation's and the activity's input and result, and a failed request's error details, are stored encrypted. All are skipped automatically if `temporal` is not on `PATH`, or when run with `-short`.
