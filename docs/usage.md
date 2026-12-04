# Usage

Calling the Outbound Connector from Go and other languages, the full options table, API keys and secrets, and allowed domains.

## Call from a Go workflow

Use the generated types in `generated/httpapi`. [`testcaller/workflow.go`](../testcaller/workflow.go) is a complete working example.

The input has a field for each part of an HTTP request (method, URL, headers, query parameters, body, credentials). Only `url` is required; every other field has a default. The output has each part of the response: status code and text, every header with all its values, and the body.

```go
c := workflow.NewNexusClient("http-endpoint", httpapi.HTTPService.ServiceName)

req := httpapi.RequestInput{
    URL:    "https://api.example.com/items",           // required
    Method: new(httpapi.RequestInputMethodPost),   // optional; GET if unset
    Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
        "Content-Type": "application/json",
    }},
    QueryParams: &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{
        "source": "workflow",
    }},
    Body:         new(`{"name":"widget"}`),               // optional
    Username:     new("reporting-bot"),                   // optional; basic auth
    APIKeyEnvVar: new("HTTP_CONNECTOR_SECRET_ITEMS"),     // optional
    // APIKeyParam: new("api_key"),                       // optional; puts the key in the query instead
}

var resp httpapi.RequestOutput
err := c.ExecuteOperation(ctx, httpapi.HTTPService.Request, req, workflow.NexusOperationOptions{
    ScheduleToCloseTimeout: time.Hour, // the Outbound Connector retries until 10 seconds before this
}).Get(ctx, &resp)
// On success: resp.StatusCode, resp.Status, resp.Headers, resp.Body, resp.DurationMillis.
// On failure: see docs/errors.md.
```

Always give the operation a timeout. The comment above is for the default activity mode. If the Outbound Connector runs with `HTTP_CONNECTOR_MODE=sync`, your Temporal server retries a failing call until this timeout instead, and if no retry succeeds the error is a `TimeoutError` rather than the endpoint's last error. The caller's code is the same in both modes. See [Errors — activity or sync mode](errors.md#activity-or-sync-mode).

This sends `POST https://api.example.com/items?source=workflow` with the JSON body and basic auth: user `reporting-bot`, password the value of `HTTP_CONNECTOR_SECRET_ITEMS` read from the Outbound Connector's environment.

## Call from another language

Use a client generated for your language from the Outbound Connector's contract; see
[Typed clients](clients.md). Or send the input as JSON from any Nexus client. The same request as
JSON:

```json
{
  "url": "https://api.example.com/items",
  "method": "POST",
  "headers": {"Content-Type": "application/json"},
  "queryParams": {"source": "workflow"},
  "body": "{\"name\":\"widget\"}",
  "username": "reporting-bot",
  "apiKeyEnvVar": "HTTP_CONNECTOR_SECRET_ITEMS"
}
```

`body` is a string, so a JSON body is a string with the JSON escaped inside it.

## Call over HTTP

You can also start the operation directly with an HTTP POST to the server's Nexus endpoint. The URL takes the endpoint's ID (not its name). Start the dev server with `--http-port 7243` to fix the HTTP port:

```bash
ID=$(temporal operator nexus endpoint get --name http-endpoint --output json | jq -r .id)
curl --include \
  --request POST "http://localhost:7243/nexus/endpoints/$ID/services/HTTPService/request" \
  --header 'Content-Type: application/json' \
  --header 'Nexus-Request-Id: my-request-1' \
  --data '{"url": "https://httpbin.org/get"}'
temporal activity result --namespace connectors --activity-id http-my-request-1
```

In activity mode (the default), the response is `201 Created` with an operation token, and `temporal activity result`, in the Outbound Connector's namespace (its `TEMPORAL_NAMESPACE`), waits for the result. The activity ID is `http-` plus the request ID you send. In sync mode, the response is the result itself, and there is no activity to ask for it.

## Options

Every field of `RequestInput`. A request with an unknown field or an unlisted method is rejected before the operation runs.

| Field | Required | Default | What it does |
|---|---|---|---|
| `url` | **Yes** | | Absolute `http` or `https` URL. |
| `method` | No | `GET` | `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, or `OPTIONS`, in upper case. |
| `headers` | No | none | Request headers; names that differ only in case are one header, so a request with both is rejected. A value that starts with `HTTP_CONNECTOR_SECRET_` names an environment variable on the Outbound Connector; the Outbound Connector sends its value instead. See [API keys and secrets](#api-keys-and-secrets). |
| `queryParams` | No | none | Query parameters, added to any already in the URL. |
| `body` | No | none | Request body, as a string. |
| `username` | No | none | Basic auth username. The password is the API key from `apiKeyEnvVar`. Needs `apiKeyEnvVar`; cannot be combined with `apiKeyParam`. |
| `apiKeyEnvVar` | No | none | Name of an environment variable on the Outbound Connector that holds an API key. Must start with `HTTP_CONNECTOR_SECRET_`. |
| `apiKeyParam` | No | none | Query parameter to put the API key in. If unset, the key goes in the `Authorization` header: as the basic auth password if `username` is set, otherwise as `Bearer <key>`. Needs `apiKeyEnvVar`. |

`RequestOutput` has `statusCode`, `status` (such as `200 OK`), `headers` (each name with a list of values), `body`, and `durationMillis`.

## API keys and secrets

API keys never enter the request input or workflow history. A request names an environment variable on the Outbound Connector (`apiKeyEnvVar`), and the Outbound Connector reads it at request time. `apiKeyParam` says where the key goes in the request: a named query parameter, or, if unset, the `Authorization` header. In the header it is the basic auth password when the request has a `username` (for APIs such as Twilio and Mailgun that pair an account name with a secret), and otherwise a `Bearer` token.

**Don't put a credential in the request itself.** A password, token or key written into `url` (including `https://user:pass@host` or a token in the path), a header's value, `queryParams` or `body` is sent as-is and stored in workflow history as plain text, unless payloads are [encrypted](encryption.md). The Outbound Connector redacts only secrets it reads from its own variables, so it won't hide these in responses or errors either. Use a `HTTP_CONNECTOR_SECRET_*` variable for every credential.

The variable's name must start with `HTTP_CONNECTOR_SECRET_`. Without that prefix, any caller could cause the Outbound Connector to forward any environment variable (such as its Temporal API key) to a URL the caller controls.

Every secret variable also needs a partner, the same name plus `_DOMAINS`, listing the hosts the secret may be sent to. Without one, the Outbound Connector doesn't start. It is a list like `HTTP_CONNECTOR_ALLOWED_DOMAINS`: comma-separated domains, each allowing itself and its subdomains, or IPv4 addresses, each allowing only itself. A request that would send a secret to any other host fails with `InvalidRequest` before anything is sent, so a caller can't send one API's key to another allowed host:

```
HTTP_CONNECTOR_SECRET_WEATHER may not be sent to "api.example.com": it isn't in HTTP_CONNECTOR_SECRET_WEATHER_DOMAINS
```

For example, with this in the Outbound Connector's terminal:

```bash
export HTTP_CONNECTOR_SECRET_WEATHER=...
export HTTP_CONNECTOR_SECRET_WEATHER_DOMAINS=api.weatherapi.com
```

a request can use it:

```json
{"url": "https://api.weatherapi.com/v1/forecast.json",
 "queryParams": {"q": "Seattle", "days": "3"},
 "apiKeyEnvVar": "HTTP_CONNECTOR_SECRET_WEATHER", "apiKeyParam": "key"}
```

Any header value can also reference a secret: if the whole value starts with `HTTP_CONNECTOR_SECRET_`, it is the name of a variable, and the Outbound Connector sends that variable's value as the header. The variable holds the entire header value, scheme included:

```bash
export HTTP_CONNECTOR_SECRET_ITEMS_AUTH='Bearer ...'
export HTTP_CONNECTOR_SECRET_ITEMS_AUTH_DOMAINS=api.example.com
```

```json
{"url": "https://api.example.com/items",
 "headers": {"Authorization": "HTTP_CONNECTOR_SECRET_ITEMS_AUTH"}}
```

For an API that takes its key in its own header:

```json
{"url": "https://api.example.com/items",
 "headers": {"X-Api-Key": "HTTP_CONNECTOR_SECRET_ITEMS_KEY"}}
```

For Stripe-style auth where the key is the username and the password is empty, put the whole encoded header in the variable:

```bash
export HTTP_CONNECTOR_SECRET_STRIPE_AUTH="Basic $(printf 'sk_live_...:' | base64)"
export HTTP_CONNECTOR_SECRET_STRIPE_AUTH_DOMAINS=api.stripe.com
```

A key one service uses on several domains lists them all, and a key on a host by address lists the address:

```bash
export HTTP_CONNECTOR_SECRET_GOOGLE_KEY_DOMAINS="google.com, googleapis.com"
export HTTP_CONNECTOR_SECRET_LAN_TOKEN_DOMAINS=10.0.0.5
```

`DISABLE ALLOWLIST` as a list lets the secret go to any host `HTTP_CONNECTOR_ALLOWED_DOMAINS` allows. A variable ending in `_DOMAINS` is always a list, never a secret, and a request can't name one as a key. A list whose secret is unset or empty also stops the Outbound Connector, which catches a misspelled name.

Any other header value is sent as-is and stored in workflow history.

The Outbound Connector also prevents keys from leaking in responses:

- **Echoes are redacted.** Some endpoints echo back what they received (httpbin does). Every secret value, and the credentials of a header variable without the scheme, is replaced with `[REDACTED]` in the response's status, headers, and body, and in error messages — raw, URL-escaped, quoted, and JSON-escaped. Base64-encoded values are not caught.
- **Redirects are off by default.** See [Redirects](#redirects).

## Redirects

By default the Outbound Connector follows no redirects, not even to the same host. A 3xx fails as a non-retryable `ClientError` whose details hold the response, including its `Location`; the caller can request that URL itself if it should be followed.

Set `HTTP_CONNECTOR_ALLOW_REDIRECTS=true` on the Outbound Connector to follow them, up to 10. Any value other than `true` or `false` (or another value Go's `strconv.ParseBool` accepts) makes the Outbound Connector exit at startup. With redirects on:

- **Never to plaintext.** A redirect from `https` to a non-`https` URL is not followed; it is returned as a `ClientError`.
- **Only to allowed domains.** Every redirect is checked against `HTTP_CONNECTOR_ALLOWED_DOMAINS` (see [Allowed domains](#allowed-domains)). With `DISABLE ALLOWLIST`, a redirect can go to any host.
- **Secrets stay with the original site.** Once a redirect goes to a host that is neither the original host nor a subdomain of it, Go drops the `Authorization` and `Cookie` headers, and the Outbound Connector also drops every header filled from an `HTTP_CONNECTOR_SECRET_*` variable. They stay dropped if a later redirect comes back. `Referer`, which would carry a query-parameter API key, is never sent on a redirect.
- **Literal headers follow.** A header with a literal value, such as `"X-Api-Key": "abc"`, is sent to every host the redirect reaches, as Go, curl and Python `requests` do. Use a secret variable for any credential.

## Allowed domains

`HTTP_CONNECTOR_ALLOWED_DOMAINS` is required. Set it on the Outbound Connector to a comma-separated list of domains, such as `temporal.io, google.com, stripe.com`. Spaces are ignored; case does not matter. A domain allows itself and all its subdomains: `temporal.io` allows `docs.temporal.io` but not `eviltemporal.io`. An IPv4 address such as `10.0.0.5` allows only that exact address, not names under it such as `x.10.0.0.5`. It must be a complete address: a partial one such as `10.0` or `0.5` is rejected, since an entry ending in a number is read as an IPv4 address. Each entry must be a bare domain of at least two labels, with no scheme, port, path, or wildcard: a single label such as `com` or `localhost` is rejected, since `com` would allow every `.com` host. An invalid or empty entry, or leaving the variable unset or empty, makes the Outbound Connector exit at startup.

To exclude part of an allowed domain, add an entry starting with `!`. `mydomain.foo, !subdomain.mydomain.foo` allows `mydomain.foo` and its subdomains, except `subdomain.mydomain.foo` and everything under it, such as `api.subdomain.mydomain.foo`. An exclusion always wins, whatever the order of the entries. It must be a subdomain of a domain on the list: an exclusion that excludes nothing, or excludes a whole listed domain, makes the Outbound Connector exit at startup, as does a list of only exclusions. A secret's `_DOMAINS` list takes exclusions the same way.

To allow any host, set it to `DISABLE ALLOWLIST` (case does not matter; it must be the whole value). The Outbound Connector then calls any `http` or `https` URL, including addresses on the Outbound Connector's own network.

A request to a disallowed host fails with `InvalidRequest`:

```
domain "example.com" is not on the Outbound Connector's list of allowed domains
```

Followed redirects are checked too. A redirect to a host not on the list is not followed and fails as a `ClientError`:

```
https://docs.example.com/start redirected to "evil.example.net", which is not on the Outbound Connector's
list of allowed domains (HTTP_CONNECTOR_ALLOWED_DOMAINS), so the redirect wasn't followed
```

The error details hold the redirect's status and headers, including the `Location` it pointed to. The list checks DNS names, not resolved addresses: an allowed name that resolves to an internal address is still called.

## APIs that report errors in a 200

The Outbound Connector decides what to do from the HTTP status code alone. For an API that answers
`200 OK` with an error or a rate limit in the body, see
[How it works: APIs that don't follow the standard](how-it-works.md#apis-that-dont-follow-the-standard).
