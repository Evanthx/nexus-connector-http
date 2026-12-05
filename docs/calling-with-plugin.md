# Calling it with the plugin

From Go workflows and activities, the easiest way to call the Outbound Connector is the **calling
plugin**: a Temporal worker plugin, added to *your* worker (the one that runs the workflows that
make requests), that holds the Nexus endpoint. Your code then calls the Outbound Connector without
naming the endpoint, with a typed helper or with an ordinary `*http.Client`.

The plugin runs nothing of the connector, reads none of its settings and checks nothing: that all
happens where the Outbound Connector runs. What it adds over [calling through Nexus
directly](calling-nexus.md) is the endpoint set once, and the drop-in `http.Client`.

## Add the plugin

```go
import "github.com/temporalio/nexus-connector-http/httpconnector/httpcaller"

w := worker.New(c, "my-queue", worker.Options{
    Plugins: []worker.Plugin{httpcaller.Plugin("http-endpoint")}, // the Nexus endpoint's name
})
```

Add it to `worker.Options.Plugins`, not `client.Options.Plugins`: on the client it would apply to
every worker made from that client. `Plugin` panics if the endpoint is empty. Your namespace must be
allowed to call the endpoint.

## From a workflow: `httpcaller.Request`

```go
resp, err := httpcaller.Request(ctx, httpapi.RequestInput{
    URL:     "https://api.example.com/items",
    Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
        "Authorization": "HTTP_CONNECTOR_SECRET_ITEMS", // sent as Bearer <key>
    }},
}, workflow.NexusOperationOptions{
    ScheduleToCloseTimeout: time.Hour, // the Outbound Connector retries until 10 seconds before this
})
```

The input and output are the contract's (see [Usage](usage.md#options)); the options are the Nexus
operation's (a zero `ScheduleToCloseTimeout` means the Outbound Connector's maximum). Errors are as in [Errors](errors.md). `httpcaller.Endpoint(ctx)` returns
the endpoint, for workflow code that calls some other way.

## The drop-in `http.Client`

`httpclient` returns an ordinary `*http.Client` that sends every request through the Outbound
Connector. Code written for `net/http`, such as a vendor SDK, uses it unchanged. One package, three
constructors:

```go
import "github.com/temporalio/nexus-connector-http/httpconnector/httpclient"

hc := httpclient.ForWorkflow(ctx)                     // in workflow code: ctx is the workflow.Context
hc := httpclient.ForActivity(ctx)                     // in an activity: ctx is its context.Context
hc := httpclient.New(temporalClient, "http-endpoint") // in any Go program

resp, err := hc.Get("https://api.example.com/items")
```

| Constructor | Starts the connector's operation with | Endpoint from | Operation ID |
|---|---|---|---|
| `ForWorkflow(ctx)` | The workflow's Nexus client: recorded in its history, so replay is safe | The calling plugin | Assigned by the workflow |
| `ForActivity(ctx)` | A standalone Nexus operation, with the activity's own client | The calling plugin | The workflow run, the activity ID and the request's position in the activity (the 2nd, ...): a retried activity rejoins the operation its first attempt started, or gets its result if it has finished, so the request isn't sent twice |
| `New(client, endpoint)` | A standalone Nexus operation, with the given client | Passed in | A new random ID per request |

Each request:

1. **Must be sendable.** A body that isn't text (UTF-8) fails at once, non-retryably: the
   contract's body is a string. An `Authorization` header must name a secret (see below). Either
   way, nothing is sent and no operation starts.
2. **Becomes a `RequestInput`:** method, URL, headers (repeated ones joined with `, `), body.
3. **Times out** at the request context's deadline, in the activity and any-program forms; with
   none, the Outbound Connector's maximum applies (`HTTP_CONNECTOR_MAX_DURATION_MINUTES`, 25 hours
   by default). If the request's context is cancelled, the operation is cancelled too.
4. **Returns** once the Outbound Connector has finished, retries included:
   - A 2xx is the response.
   - A final HTTP failure, such as a `404`, or a `503` retried until the timeout, is a normal
     `*http.Response`, as `http.Client` returns non-2xx statuses.
   - A failure with no usable response (a host not allowed, a network error, a request rejected
     at start, a 2xx whose body was too large or not text) is an error; `errors.As` finds the
     Outbound Connector's `ApplicationError` in it ([Errors](errors.md)).

The Outbound Connector follows redirects itself (`HTTP_CONNECTOR_ALLOW_REDIRECTS`), so the client's
`CheckRedirect` never runs: a 3xx comes back as it is. Response bodies are at most 2 MiB, and
nothing is streamed.

### Secrets in the drop-in

Headers pass through untouched, so the [secrets rule](usage.md#api-keys-and-secrets) applies: set
the API key to the **name** of an `HTTP_CONNECTOR_SECRET_*` variable, and the Outbound Connector
puts the key in its place.

```go
func ChargeCard(ctx context.Context, in ChargeInput) error {
    stripe.SetHTTPClient(httpclient.ForActivity(ctx))
    stripe.Key = "HTTP_CONNECTOR_SECRET_STRIPE" // the variable's name, not the key
    ...
}
```

If `Authorization` doesn't contain an `HTTP_CONNECTOR_SECRET_` name, the request fails before
anything is sent: the credential would be stored in workflow history, visible to anyone who can read
it. A `Basic` header, as `SetBasicAuth` makes, is decoded, and if the name is inside it is passed on
as `Basic user:NAME`, which the Outbound Connector encodes again with the key. A key in a query
parameter or another header, such as `X-Api-Key`, isn't checked: put the name there too. A query
parameter that names a secret, as in `?api_key=HTTP_CONNECTOR_SECRET_X`, is passed to the connector
as one of its query parameters, where the Outbound Connector fills it in (percent-encoded or not); it
may appear only once. A secret name in the wrong case, such as `http_connector_secret_x`, or a URL
with a user name or password in it (`https://user:pass@host`), fails the request before anything is
sent: use `SetBasicAuth(user, "HTTP_CONNECTOR_SECRET_X")` for basic auth.

### Caveats, by form

- **Workflow:** don't set `http.Client.Timeout` or a deadline on the request's context: Go then uses
  real timers, which aren't replay-safe. The operation has no timeout of its own, so the Outbound
  Connector's maximum applies; for a shorter one use `httpcaller.Request` with options. Vendor SDKs
  that sleep or start goroutines (many retry with `time.Sleep`) aren't safe in workflow code: run
  them in an activity with `ForActivity`. The repo's end-to-end test replays a workflow that uses
  the drop-in, to prove the plain use is replay-safe.
- **Activity:** each request is billed as your activity plus the connector's Nexus operation and
  activity. The activity waits for the result, so its start-to-close timeout must cover the call,
  including the Outbound Connector's retries, and be at least one Outbound Connector attempt plus
  10 seconds (70 seconds by default). Pass the activity's context to the request
  (`http.NewRequestWithContext(ctx, ...)`) so the operation ends with the attempt. The activity must
  make its requests in the same order on every attempt, so a retry rejoins the right operations.
- **Activity and any program:** they start standalone Nexus operations, which the Temporal server
  must allow: on a dev server, `--dynamic-config-value nexusoperation.enableStandalone=true`.

## Encryption

The plugin doesn't touch codecs. Encryption works end to end when your workers and the Outbound
Connector use the same codec and keys ([Encryption](encryption.md)):

- `httpcaller.Request`, `ForWorkflow` and `ForActivity` use your worker's own data converter, so
  they encrypt and decrypt with whatever codec it already has.
- `New(client, endpoint)` uses the client you pass, so that client needs the codec.
- The Outbound Connector uses the same codec through its codec server (`TEMPORAL_CODEC_ENDPOINT`).

A plugin can't set a codec from `worker.Options.Plugins` (a codec is a client option), and setting
one would replace a codec you already have.

## A working example

[`testcaller/workflow.go`](../testcaller/workflow.go)'s `DemoWorkflow` makes one request with
`httpcaller.Request`, one with the drop-in client and one through Nexus directly. Run it with the
test caller's worker and `go run ./testcaller/starter -demo` (see [Testing](testing.md)).
[`testcaller/e2e_test.go`](../testcaller/e2e_test.go) also calls `ForActivity` from an activity and
`New` from plain Go.
