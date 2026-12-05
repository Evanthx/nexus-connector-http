# Calling it through Nexus directly

Any workflow, in any language Temporal supports, can call the Outbound Connector with its SDK's
Nexus client: name the endpoint, the service `HTTPService` and the operation `request`, and pass a
`RequestInput`. Go workflows can also use [the calling plugin](calling-with-plugin.md), which
holds the endpoint for them and adds a drop-in `http.Client`; a Go plugin can't be used from
another language's process.

The input and output are in the contract, [`http.nexusrpc.yaml`](../http.nexusrpc.yaml); every
field is in [Usage](usage.md#options), and API keys follow [the secrets
rule](usage.md#api-keys-and-secrets): name the `HTTP_CONNECTOR_SECRET_*` variable in a header or
query parameter value, never the key.

## Go

Use the generated types in `generated/httpapi`. [`testcaller/workflow.go`](../testcaller/workflow.go)'s
`CallerWorkflow` is a complete working example.

```go
c := workflow.NewNexusClient("http-endpoint", httpapi.HTTPService.ServiceName)

req := httpapi.RequestInput{
    URL:    "https://api.example.com/items",         // required
    Method: new(httpapi.RequestInputMethodPost),     // optional; GET if unset
    Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
        "Content-Type":  "application/json",
        "Authorization": "HTTP_CONNECTOR_SECRET_ITEMS", // sent as Bearer <key>
    }},
    QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{
        "source": "workflow",
    }},
    Body: new(`{"name":"widget"}`), // optional; text only
}

var resp httpapi.RequestOutput
err := c.ExecuteOperation(ctx, httpapi.HTTPService.Request, req, workflow.NexusOperationOptions{
    ScheduleToCloseTimeout: time.Hour, // the Outbound Connector retries until 10 seconds before this
}).Get(ctx, &resp)
// On success: resp.StatusCode, resp.Status, resp.Headers, resp.Body, resp.DurationMillis.
// On failure: see docs/errors.md.
```

Always give the operation a timeout: the Outbound Connector retries until 10 seconds before it. See
[Errors — timeouts](errors.md#timeouts).

## Other languages

nexgen generates typed callers for Java, Python and TypeScript from the contract; see [Typed
clients](clients.md). .NET callers write the call by hand with the SDK's Nexus client. Or send the
input as JSON from any Nexus client:

```json
{
  "url": "https://api.example.com/items",
  "method": "POST",
  "headers": {"Content-Type": "application/json", "Authorization": "HTTP_CONNECTOR_SECRET_ITEMS"},
  "queryParams": {"source": "workflow"},
  "body": "{\"name\":\"widget\"}"
}
```

`body` is a string, so a JSON body is a string with the JSON escaped inside it. A request that
breaks the contract is rejected with a `BAD_REQUEST` handler error, which doesn't name the field.

## Over HTTP

You can also start the operation with an HTTP POST to the server's Nexus endpoint; see
[Usage — call over HTTP](usage.md#call-over-http).

## Encryption

Your workers need the same codec and keys as the Outbound Connector; see [Encryption](encryption.md).
