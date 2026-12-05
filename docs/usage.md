# Usage

The request's options, API keys and secrets, redirects, and allowed domains. To call the Outbound
Connector:

- [Calling it with the plugin](calling-with-plugin.md), from Go workflows and activities: the
  calling plugin, `httpcaller.Request`, and the drop-in `http.Client` (`httpclient`) for workflows,
  activities and any Go program.
- [Calling it through Nexus directly](calling-nexus.md), from any language: a Nexus client
  on the endpoint, typed clients, raw JSON.

A request as JSON, the same in every language:

```json
{
  "url": "https://api.example.com/items",
  "method": "POST",
  "headers": {"Content-Type": "application/json", "Authorization": "HTTP_CONNECTOR_SECRET_ITEMS"},
  "queryParams": {"source": "workflow"},
  "body": "{\"name\":\"widget\"}"
}
```

This sends `POST https://api.example.com/items?source=workflow` with the JSON body and
`Authorization: Bearer <key>`, the key being the value of `HTTP_CONNECTOR_SECRET_ITEMS` in the
Outbound Connector's environment. `body` is a string, so a JSON body is a string with the JSON
escaped inside it, and it must be text (UTF-8).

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

The response is `201 Created` with an operation token, and `temporal activity result`, in the Outbound Connector's namespace (its `TEMPORAL_NAMESPACE`), waits for the result. The activity ID is `http-` plus the request ID you send.

## Options

Every field of `RequestInput`. A request with an unknown field or an unlisted method is rejected before the operation runs.

| Field | Required | Default | What it does |
|---|---|---|---|
| `url` | **Yes** | | Absolute `http` or `https` URL. |
| `method` | No | `GET` | `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, or `OPTIONS`, in upper case. |
| `headers` | No | none | Request headers; names that differ only in case are one header, so a request with both is rejected. `HTTP_CONNECTOR_SECRET_<NAME>` anywhere in a value is replaced with that variable's value on the Outbound Connector. See [API keys and secrets](#api-keys-and-secrets). |
| `queryParams` | No | none | Query parameters, added to any already in the URL. `HTTP_CONNECTOR_SECRET_<NAME>` in a value is replaced, as in headers. |
| `body` | No | none | Request body, as a string: text only. Never searched for secret names. |

`RequestOutput` has `statusCode`, `status` (such as `200 OK`), `headers` (each name with a list of values), `body`, and `durationMillis`. A `2xx` whose body isn't text (UTF-8) can't be returned as the string `body`, so it fails, not retried, saying the server received the request; see [Errors](errors.md).

## API keys and secrets

API keys never enter the request or workflow history. **One rule:** in a header value or a query
parameter value, `HTTP_CONNECTOR_SECRET_<NAME>` is replaced in place with that environment
variable's value on the Outbound Connector. The variable holds **only the key**, such as
`sk_live_...`, never a scheme. The name is `HTTP_CONNECTOR_SECRET_` followed by upper-case letters,
digits and underscores.

**One convenience:** if `Authorization`'s whole value is the name, with no scheme, the Outbound
Connector puts `Bearer ` in front.

| Where | Value in the request | Sent as |
|---|---|---|
| `headers["Authorization"]` | `HTTP_CONNECTOR_SECRET_X` | `Bearer <key>` |
| `headers["Authorization"]` | `Bearer HTTP_CONNECTOR_SECRET_X` (or `Token …`, any scheme) | `Bearer <key>` |
| `headers["Authorization"]` | `Basic user:HTTP_CONNECTOR_SECRET_X` or `Basic HTTP_CONNECTOR_SECRET_X:` (plain, not base64) | `Basic base64(user:<key>)` or `Basic base64(<key>:)` |
| `headers["Authorization"]` | `Basic HTTP_CONNECTOR_SECRET_X`, no colon: the variable holds the base64 credentials | `Basic <key>` |
| any other header | `HTTP_CONNECTOR_SECRET_X`, or `key=HTTP_CONNECTOR_SECRET_X` | `<key>`, or `key=<key>` |
| `queryParams` | `HTTP_CONNECTOR_SECRET_X` | `<key>` |

Header names match case-insensitively; secret names don't. A name in a header or query parameter
value written in another case, such as `http_connector_secret_x` or `HTTP_CONNECTOR_SECRET_Weather`,
fails the request, not retried, saying how to write it; nothing is sent. `url` and `body` are never
searched: a name there is sent as it is, since filling in a secret anywhere in content the caller
controls could send it anywhere.

For example, with this in the Outbound Connector's terminal:

```bash
export HTTP_CONNECTOR_SECRET_WEATHER=...                  # only the key
export HTTP_CONNECTOR_SECRET_WEATHER_DOMAINS=api.weatherapi.com
```

a request can put the key in a query parameter:

```json
{"url": "https://api.weatherapi.com/v1/forecast.json",
 "queryParams": {"q": "Seattle", "days": "3", "key": "HTTP_CONNECTOR_SECRET_WEATHER"}}
```

As a Bearer token:

```json
{"url": "https://api.example.com/items",
 "headers": {"Authorization": "HTTP_CONNECTOR_SECRET_ITEMS"}}
```

In the API's own header:

```json
{"url": "https://api.example.com/items",
 "headers": {"X-Api-Key": "HTTP_CONNECTOR_SECRET_ITEMS_KEY"}}
```

As the basic auth password, for APIs such as Twilio and Mailgun that pair an account name with a
secret, or Stripe-style with the key as the user and an empty password (`Basic HTTP_CONNECTOR_SECRET_STRIPE:`):

```json
{"url": "https://api.twilio.com/2010-04-01/Accounts.json",
 "headers": {"Authorization": "Basic AC123:HTTP_CONNECTOR_SECRET_TWILIO"}}
```

**A variable that starts with `Bearer ` or `Basic `** (any letter case), **or looks like
`<scheme> <key>`** (one word, a space, then text with no space, such as `token ghp_...`), stops the
Outbound Connector at startup, naming the variable, never its value:

```
HTTP_CONNECTOR_SECRET_STRIPE starts with "Bearer ": it should hold only the key; the Outbound Connector adds the scheme
HTTP_CONNECTOR_SECRET_GH looks like "<scheme> <key>": it should hold only the key; the Outbound Connector adds the scheme (Bearer for a bare name in Authorization)
```

That also catches a variable set up for earlier versions, which held the whole header: keep only
the key in it, and put the scheme in the request, or let `Authorization` default to `Bearer`.

**A variable whose name has anything but `A-Z`, `0-9` and `_` after `HTTP_CONNECTOR_SECRET_`**, such
as `HTTP_CONNECTOR_SECRET_Stripe`, also stops the Outbound Connector at startup: a request matches
only those characters, so it could never name that variable, and would match a shorter one instead.

**Don't put a credential in the request itself.** A URL with a user name or password in it
(`https://user:pass@host`) is refused, never sent; use `Basic user:HTTP_CONNECTOR_SECRET_X` instead.
A password, token or key written anywhere else in `url` (such as a token in the path), a header's value, `queryParams` or
`body` is sent as-is and stored in workflow history as plain text, unless payloads are
[encrypted](encryption.md). The Outbound Connector redacts only secrets it reads from its own
variables, so it won't hide these in responses or errors either.

The variable's name must start with `HTTP_CONNECTOR_SECRET_`. Without that prefix, any caller could
cause the Outbound Connector to forward any environment variable (such as its Temporal API key) to
a URL the caller controls; any other name is sent as the literal text.

Every secret variable also needs a partner, the same name plus `_DOMAINS`, listing the hosts the secret may be sent to. Without one, the Outbound Connector doesn't start. It is a list like `HTTP_CONNECTOR_ALLOWED_DOMAINS`: comma-separated domains, each allowing itself and its subdomains, or IPv4 addresses, each allowing only itself. A request that would send a secret to any other host fails, not retried, before anything is sent, so a caller can't send one API's key to another allowed host:

```
HTTP_CONNECTOR_SECRET_WEATHER may not be sent to "api.example.com": it isn't in HTTP_CONNECTOR_SECRET_WEATHER_DOMAINS
```

A key one service uses on several domains lists them all, and a key on a host by address lists the address:

```bash
export HTTP_CONNECTOR_SECRET_GOOGLE_KEY_DOMAINS="google.com, googleapis.com"
export HTTP_CONNECTOR_SECRET_LAN_TOKEN_DOMAINS=10.0.0.5
```

`DISABLE ALLOWLIST` as a list lets the secret go to any host `HTTP_CONNECTOR_ALLOWED_DOMAINS` allows. A variable ending in `_DOMAINS` is always a list, never a secret, and a request can't name one as a key. A list whose secret is unset or empty also stops the Outbound Connector, which catches a misspelled name.

The rate-limit key (see [Errors — rate limiting](errors.md)) is the URL plus the names of the
secret variables the request names, never their values.

The Outbound Connector also prevents keys from leaking in responses:

- **Echoes are redacted.** Some endpoints echo back what they received (httpbin does). Every secret value, and the base64 credentials of a `Basic user:NAME` header, is replaced with `[REDACTED]` in the response's status, headers, and body, and in error messages — raw, URL-escaped, quoted, and JSON-escaped. Other encodings of a key are not caught.
- **Redirects are off by default.** See [Redirects](#redirects).

## Redirects

By default the Outbound Connector follows no redirects, not even to the same host. A 3xx fails as a non-retryable error whose detail is the response, including its `Location`; the caller can request that URL itself if it should be followed.

Set `HTTP_CONNECTOR_ALLOW_REDIRECTS=true` on the Outbound Connector to follow them, up to 10. Any value other than `true` or `false` (or another value Go's `strconv.ParseBool` accepts) makes the Outbound Connector exit at startup. With redirects on:

- **Never to plaintext.** A redirect from `https` to a non-`https` URL is not followed; it fails as a non-retryable error with the 3xx as its detail.
- **Only to allowed domains.** Every redirect is checked against `HTTP_CONNECTOR_ALLOWED_DOMAINS` (see [Allowed domains](#allowed-domains)). With `DISABLE ALLOWLIST`, a redirect can go to any host.
- **Secrets stay with the original site.** Once a redirect goes to a host that is neither the original host nor a subdomain of it, Go drops the `Authorization` and `Cookie` headers, and the Outbound Connector also drops every header filled from an `HTTP_CONNECTOR_SECRET_*` variable. They stay dropped if a later redirect comes back. On the original site, a header is also dropped on a redirect to a host one of its secrets' `_DOMAINS` lists doesn't allow, such as a subdomain the list excludes. A key in a query parameter isn't carried to the redirect's URL. `Referer`, which would carry it, is never sent on a redirect.
- **A `Location` that can't be parsed** isn't followed: the 3xx is the response, which fails, not retried, so a request the server already received is never sent again.
- **Literal headers follow.** A header with a literal value, such as `"X-Api-Key": "abc"`, is sent to every host the redirect reaches, as Go, curl and Python `requests` do. Use a secret variable for any credential.

## Allowed domains

`HTTP_CONNECTOR_ALLOWED_DOMAINS` is required. Set it on the Outbound Connector to a comma-separated list of domains, such as `temporal.io, google.com, stripe.com`. Spaces are ignored; case does not matter. A domain allows itself and all its subdomains: `temporal.io` allows `docs.temporal.io` but not `eviltemporal.io`. An IPv4 address such as `10.0.0.5` allows only that exact address, not names under it such as `x.10.0.0.5`. It must be a complete address: a partial one such as `10.0` or `0.5` is rejected, since an entry ending in a number is read as an IPv4 address. Each entry must be a bare domain of at least two labels, with no scheme, port, path, or wildcard: a single label such as `com` or `localhost` is rejected, since `com` would allow every `.com` host. An invalid or empty entry, or leaving the variable unset or empty, makes the Outbound Connector exit at startup.

To exclude part of an allowed domain, add an entry starting with `!`. `mydomain.foo, !subdomain.mydomain.foo` allows `mydomain.foo` and its subdomains, except `subdomain.mydomain.foo` and everything under it, such as `api.subdomain.mydomain.foo`. An exclusion always wins, whatever the order of the entries. It must be a subdomain of a domain on the list: an exclusion that excludes nothing, or excludes a whole listed domain, makes the Outbound Connector exit at startup, as does a list of only exclusions. A secret's `_DOMAINS` list takes exclusions the same way. Write an internationalized domain in its ASCII form, such as `xn--bcher-kva.example.com` for `bücher.example.com`: a request's host is converted to that form, as Go does before connecting, before it is matched.

To allow any host, set it to `DISABLE ALLOWLIST` (case does not matter; it must be the whole value). The Outbound Connector then calls any `http` or `https` URL, including addresses on the Outbound Connector's own network.

A request to a disallowed host is rejected when the operation starts, with a `BAD_REQUEST` handler error:

```
domain "example.com" is not on the Outbound Connector's list of allowed domains
```

Followed redirects are checked too. A redirect to a host not on the list is not followed and fails as a non-retryable error, with the redirect as its detail:

```
https://docs.example.com/start redirected to "evil.example.net", which is not on the Outbound Connector's
list of allowed domains (HTTP_CONNECTOR_ALLOWED_DOMAINS), so the redirect wasn't followed
```

The error details hold the redirect's status and headers, including the `Location` it pointed to. The list checks DNS names, not resolved addresses: an allowed name that resolves to an internal address is still called.

## APIs that report errors in a 200

The Outbound Connector decides what to do from the HTTP status code alone. For an API that answers
`200 OK` with an error or a rate limit in the body, see
[How it works: APIs that don't follow the standard](how-it-works.md#apis-that-dont-follow-the-standard).
