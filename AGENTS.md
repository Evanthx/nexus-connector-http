# AGENTS.md

Instructions for AI agents that set up, run, call, and change this Outbound Connector. The `docs/`
directory has the full explanations for humans; this file has what you need to act, and the
mistakes to avoid.

## Repo layout

```
http.nexusrpc.yaml          the contract (source of truth for the wire format)
endpoint-description.md     the endpoint description shown in the Temporal UI
cmd/outbound/               the Outbound Connector's process
httpconnector/              all connector logic
setup/                      every environment variable (settings.go) and the Config it loads
configui/                   the setup page (make configui); gendocs/ writes docs/setup.md's tables
generated/httpapi/          Go types generated from the contract — do not edit
testcaller/                 test workflow, worker, starter, and end-to-end tests
version/                    Version, the release version (see RELEASING.md)
nexus-connector-shared/     code every Go connector shares (settings, Temporal client, encryption,
                            startup, report, deadline, the setup page, demo codec); the same in every
                            Go connector repo, synced, never edited here alone: see its README.md
docs/
  setup.md                  prerequisites, running locally, Temporal Cloud
  usage.md                  calling from Go and other languages, options, secrets
  errors.md                 error types, timeouts, rate limiting, activity or sync mode, known
                            limitations
  testing.md                test workflow and test suites
  how-it-works.md           architecture, packages, path of a request, changing the contract
  troubleshooting.md        common errors and fixes
  encryption.md             encrypting every payload with the user's codec (codec server or compiled
                            in), what is and isn't encrypted, the encrypted test workflow
RELEASING.md                releasing a version: bump version/version.go, then the Prepare release
                            and Publish release workflows
```

## What this is

A Temporal connector that makes **outbound HTTP requests** for workflows in other namespaces (Go,
module `github.com/temporalio/nexus-connector-http`). It runs as one program, the Outbound
Connector. It serves one Nexus operation, `HTTPService.request`, behind a Nexus endpoint. A
caller sends a `RequestInput` (URL, method, headers, query parameters, body, credentials) and
gets a `RequestOutput` (status, headers, body) back. It is write-only: it makes the request it is
given and returns the response, and never polls.

`HTTP_CONNECTOR_MODE` chooses how the operation runs each call:

- `activity` (default): the operation is backed by a **standalone activity**, not a workflow: it
  calls `temporalnexus.StartActivity` to start `Request`, and the server completes the Nexus
  operation through a completion callback when the activity finishes. The activity's retry policy
  (the Outbound Connector's) does all retrying, and the caller gets the last real error.
- `sync`: a **synchronous Nexus operation** (`nexus.NewSyncOperation`), with no activity. It makes
  one attempt within the Nexus request (about 10 seconds; it gives up 1s before the deadline) and
  replies. The **caller's** Temporal server retries retryable failures with its own backoff, and a
  caller whose retries never succeed gets a `TimeoutError`, not the Outbound Connector's error.
  Cheaper: one Nexus operation, no activity actions.

Use sync for fast (well under 10 seconds), idempotent calls where a timeout error on persistent
failure is acceptable; activity for slow endpoints, strict rate-limit handling, or when callers need
the real error. docs/errors.md#activity-or-sync-mode compares them.

## Requirements

- Go 1.26 or later, and Go SDK v1.50 or later (`temporalnexus.StartActivity`).
- Temporal Server 1.32 or later (Temporal CLI 1.9.1 or later for a local dev server), or Temporal
  Cloud. In activity mode (the default), the Outbound Connector's namespace needs **standalone
  activities with completion callbacks** (sync mode doesn't):
  - Dev server: `--dynamic-config-value activity.enableCallbacks=true`.
  - Without it, every call fails with `handler error (BAD_REQUEST)` and the Outbound Connector logs
    `completion callbacks are not enabled for this namespace`.
  - On Temporal Cloud, ask the user to confirm with Temporal that it is enabled for the namespace.
    Don't assume.
- Network access from the Outbound Connector to the URLs callers will request.

The Outbound Connector, the test caller's worker, and the starter connect to Temporal like the `temporal` CLI,
with `envconfig`: `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`,
`TEMPORAL_PROFILE`, and the CLI's profile file. With none, `localhost:7233`. The Outbound
Connector's namespace (`TEMPORAL_NAMESPACE` or the profile file) and task queue (`NEXUS_TASK_QUEUE`)
have **no default**: it won't start without both, so a missing setting can't silently send work to,
or share a queue with, another deployment. The examples use `connectors` and `nexus-connector-http`.
Any namespace works, including `default`. The test caller's namespace defaults to `http-testcaller`.
Copies with the same namespace and task queue share the same work: give each Outbound Connector its
own task queue, or the same configuration if they are meant to share work.

## Run the Outbound Connector

1. **Start Temporal** (local):

   ```bash
   temporal server start-dev \
     --dynamic-config-value activity.enableCallbacks=true \
     --namespace connectors --namespace http-testcaller
   ```

   Add `--http-port 7243` if anything will call the endpoint over plain HTTP.
2. **Create the Nexus endpoint** targeting the Outbound Connector's namespace and task queue
   (`TEMPORAL_NAMESPACE` and `NEXUS_TASK_QUEUE` in step 3):

   ```bash
   temporal operator nexus endpoint create --name http-endpoint \
     --target-namespace connectors --target-task-queue nexus-connector-http \
     --description-file ./endpoint-description.md
   ```

   The dev server keeps endpoints in memory: create it again after every restart. On Temporal
   Cloud, create it in the Cloud UI or with `tcld`, and allow the callers' namespaces to call it.
3. **Export secrets, then run the Outbound Connector** in the same terminal:

   ```bash
   export TEMPORAL_NAMESPACE=connectors   # required; the endpoint's target namespace
   export NEXUS_TASK_QUEUE=nexus-connector-http   # required; the endpoint's target task queue
   export HTTP_CONNECTOR_ALLOWED_DOMAINS="httpbin.org"   # required; or "DISABLE ALLOWLIST"
   export HTTP_CONNECTOR_SECRET_WEATHER=...   # any API keys callers will name,
   export HTTP_CONNECTOR_SECRET_WEATHER_DOMAINS=api.weatherapi.com   # each with its hosts
   go run ./cmd/outbound
   ```

   To work out and test the variables with the user, run `make configui` and have them open
   http://localhost:8090 (localhost only). Its Test checks every variable as startup does, connects
   to Temporal, checks the namespace and that an endpoint targets it and `NEXUS_TASK_QUEUE`, and
   can send one GET through the Outbound Connector's request code. It changes no environment; it lists the
   `export` lines. The full list of variables is in docs/setup.md, generated from
   `setup/settings.go`.

   | Variable | Value |
   |---|---|
   | `NEXUS_TASK_QUEUE` | **Required**, no default. The task queue the Outbound Connector polls and its endpoint targets. Unset makes the Outbound Connector exit at startup. |
   | `HTTP_CONNECTOR_MODE` | Optional. `activity` (default) or `sync`, any case; see What this is. Any other value makes the Outbound Connector exit at startup. |
   | `HTTP_CONNECTOR_SECRET_*` | API keys callers can name in `apiKeyEnvVar`, or as any header's whole value. |
   | `HTTP_CONNECTOR_SECRET_*_DOMAINS` | **Required for each secret.** Where it may be sent: a list like `HTTP_CONNECTOR_ALLOWED_DOMAINS` (domains with their subdomains, exact IPv4 addresses, `!` exclusions, or `DISABLE ALLOWLIST` for any allowed host). A secret without one, or one whose secret is unset or empty, makes the Outbound Connector exit at startup. A `_DOMAINS` variable is never a secret. |
   | `HTTP_CONNECTOR_RATE_LIMIT_MINUTES` | Optional. Whole minutes ≥ 1, default 5. Any other value makes the Outbound Connector exit at startup. |
   | `HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS` | Optional. Whole seconds ≥ 10, default 60. One attempt's `StartToCloseTimeout`; each HTTP request times out 5s sooner. A caller's Nexus timeout must be at least this + 10s. In sync mode it only caps each request. Any other value makes the Outbound Connector exit at startup. |
   | `HTTP_CONNECTOR_MAX_DURATION_MINUTES` | Optional. Whole minutes ≥ 1, default 1500 (25h). The longest a call retries, when the caller's timeout is longer or unset. Not used in sync mode. Any other value makes the Outbound Connector exit at startup. |
   | `HTTP_CONNECTOR_ALLOW_REDIRECTS` | Optional. `true` or `false` (anything `strconv.ParseBool` takes), default `false`: no redirect is followed, even on the same host. Any other value makes the Outbound Connector exit at startup. |
   | `HTTP_CONNECTOR_ALLOWED_DOMAINS` | **Required.** Comma-separated domains, e.g. `temporal.io, api.stripe.com`; spaces ignored. Each allows itself and its subdomains; an entry starting with `!` (`Exclude`), such as `!internal.temporal.io`, excludes that host and its subdomains whatever the order, and must be a subdomain of a listed domain. `DISABLE ALLOWLIST` (`DisableAllowlist`, any case) as the whole value allows any host. Unset or empty, or an entry that isn't a bare domain of at least two labels (scheme, port, path, `*`, empty, a single label such as `com` or `localhost`, or a partial IPv4 address such as `10.0`), makes the Outbound Connector exit at startup. An IPv4 entry matches only that address. |
   | `TEMPORAL_*` | As above. `TEMPORAL_NAMESPACE` is required unless the profile file sets the namespace. Every one `envconfig` reads is in `settings.Temporal`'s section. |
   | `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY` | Optional, read by Go itself (and lower case when upper is unset or empty), not the Outbound Connector's code. Requests use them; the gRPC connection to Temporal uses `HTTPS_PROXY` and `NO_PROXY`. |

## Call it

From a workflow, with a Nexus client for `HTTPService` on the endpoint. Go callers use
`generated/httpapi`; `testcaller/workflow.go` (`CallerWorkflow`) is a working example to copy.
Other languages generate types from `http.nexusrpc.yaml` with nexgen (docs/clients.md; `make clients` shows all four languages).

```go
c := workflow.NewNexusClient("http-endpoint", httpapi.HTTPService.ServiceName)
req := httpapi.RequestInput{URL: "https://api.example.com/items"}
var resp httpapi.RequestOutput
err := c.ExecuteOperation(ctx, httpapi.HTTPService.Request, req, workflow.NexusOperationOptions{
    ScheduleToCloseTimeout: time.Hour, // activity mode: the Outbound Connector retries until 10s before this
}).Get(ctx, &resp)
```

The input as JSON:

```json
{"url": "https://api.example.com/items", "method": "POST",
 "headers": {"Content-Type": "application/json"}, "queryParams": {"source": "workflow"},
 "body": "{\"name\":\"widget\"}", "username": "reporting-bot",
 "apiKeyEnvVar": "HTTP_CONNECTOR_SECRET_ITEMS"}
```

| Field | Default | Notes |
|---|---|---|
| `url` | required | Absolute `http` or `https`. |
| `method` | `GET` | `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, `OPTIONS`, upper case. |
| `headers`, `queryParams` | none | String maps. Query parameters are added to any in the URL. |
| `body` | none | A string; text only, so a JSON body is escaped inside it. |
| `apiKeyEnvVar` | none | Name of a variable on the Outbound Connector, starting `HTTP_CONNECTOR_SECRET_`. |
| `apiKeyParam` | none | Query parameter for the key. Unset: the key goes in `Authorization`, as `Bearer <key>`, or as the basic auth password with `username`. |
| `username` | none | Basic auth user. Needs `apiKeyEnvVar`; can't be used with `apiKeyParam`. |

Only a **2xx** is a result. Redirects aren't followed unless `HTTP_CONNECTOR_ALLOW_REDIRECTS` is
true; an unfollowed 3xx is a `ClientError` with its response. When true, they follow Go's default
policy (up to 10), except https → http, and except to a host outside
`HTTP_CONNECTOR_ALLOWED_DOMAINS` unless it is `DISABLE ALLOWLIST`. `Referer` is never sent on a redirect, and once a
redirect leaves the original host and its subdomains, headers filled from a secret are dropped,
as Go drops `Authorization` and `Cookie`. Headers with literal values follow the redirect.

## Encryption

To keep data from reaching Temporal unencrypted, set `TEMPORAL_CODEC_ENDPOINT` (and
`TEMPORAL_CODEC_AUTH` if needed) on the Outbound Connector to the user's payload codec server, or
build it with a codec appended to `codec.PayloadCodecs` in an `init`. The callers' workers must use
the same codec and keys. The Outbound Connector checks the codec at startup and waits for it. The
HTTP API gets requests decrypted. Errors are encrypted too (details, message, stack trace; the type
stays readable), so callers need the same failure converter to read them. `docs/encryption.md` has the setup, what is
and isn't encrypted, and the demo (`DEMO_ENCRYPTION_KEY`,
`go run ./nexus-connector-shared/test/encryption/codecserver`).

## Rules that break things when ignored

- **The caller's Nexus timeout sets how long the Outbound Connector retries** (activity mode): until
  `deadline.CallbackMargin` (10s) before it, then the caller gets the Outbound Connector's last
  error, not a timeout. The Outbound Connector reads it from the `operation-timeout` header, which
  the caller's server sets to the smaller of the operation's remaining `ScheduleToCloseTimeout` and
  its `StartToCloseTimeout`. No header, or more time than `HTTP_CONNECTOR_MAX_DURATION_MINUTES`,
  means the maximum. A timeout under one attempt (`HTTP_CONNECTOR_ATTEMPT_TIMEOUT_SECONDS`, 60s by
  default) + 10s fails at once with `InvalidRequest`. Cancelling the caller's workflow cancels the
  activity.
- **In sync mode, a call must finish within one Nexus request** (10s by default, set by the
  caller's server: `component.nexusoperations.request.timeout`). A slower endpoint fails every
  attempt with `Transient` `no response before the Nexus request's deadline`, the caller's server
  retries until the caller's timeout, and the caller gets only `operation timed out (type:
  ScheduleToClose)`; the reason is on the caller workflow's pending Nexus operation (`temporal
  workflow describe`). Use activity mode for slow endpoints, strict rate-limit waits, or callers that
  need the real error. In sync mode the caller's server retries on its own backoff (1s initial,
  exponential, up to 1h; the server-wide dynamic config
  `component.nexusoperations.retryPolicy.initialInterval` and `.maxInterval`, which neither the
  caller nor the Outbound Connector can set per call), not after the rate-limit
  window: the cache refuses those retries unsent until it ends. `HTTP_CONNECTOR_MAX_DURATION_MINUTES`
  and the too-short-timeout check don't apply, so the caller's timeout is the only limit.
- **Never put a secret in the request.** Name a `HTTP_CONNECTOR_SECRET_*` variable in
  `apiKeyEnvVar`, or as any header's whole value, such as `Authorization` or `X-Api-Key` (the
  variable then holds the whole header value, scheme included, e.g. `Bearer ...` or
  `Basic <base64>` for Stripe-style auth). Any other header value is sent and stored in workflow
  history as is. Export the variable in the Outbound Connector's environment, not the caller's, with its
  `_DOMAINS` list: a request that would send it to a host not on that list fails with
  `InvalidRequest`, unsent, so one API's key can't be sent to another allowed host.
- **A caller with no Nexus timeout retries a failing endpoint for 25 hours** (the default
  maximum) in activity mode, and with no limit from the Outbound Connector in sync mode. Give the
  operation a short timeout when trying things out.
- **The rate-limit cache is per Outbound Connector process and in memory.** A 429 holds back every request with the
  same key (URL plus username, else key variable name, else `Authorization` variable name, else
  `anon`) for the window, or the 429's `Retry-After` if shorter, without sending them. Restarting the Outbound Connector clears it; several Outbound Connector
  processes each probe on their own.
- **`HTTP_CONNECTOR_ALLOWED_DOMAINS` is required**; the Outbound Connector won't start without it. With
  `DISABLE ALLOWLIST`, the Outbound Connector calls any URL, including ones on its own network. Tell the user
  if that matters where it runs. The list checks the request's URL and
  every followed redirect: a redirect to a host not on it isn't followed, and fails as a `ClientError`
  naming the host. It checks names, not the addresses they resolve to.
- **Body limit 2 MiB**, and the response must fit Temporal's payload limit (2 MB by default).

## Check it is working

- The Outbound Connector logs a startup report, then `Starting worker on namespace "connectors",
  task queue "nexus-connector-http"` (the values set). The report lists the settings
  (`NEXUS_TASK_QUEUE` first; defaults marked; `HTTP_CONNECTOR_MODE` first under Requests), the Temporal namespace, address and `payload codec`
  (`none: ...` unless `TEMPORAL_CODEC_ENDPOINT` is set; see Encryption), then what it will do: serve
  the task queue, how each call runs (`Run each call as a standalone activity
  (HTTP_CONNECTOR_MODE=activity), ...` or `Run each call within its Nexus request, with no activity
  (HTTP_CONNECTOR_MODE=sync): ...`), the allowlist (`Only calls to
  these domains are allowed (HTTP_CONNECTOR_ALLOWED_DOMAINS): ...`, or `Calls to any domain are
  allowed: the allowlist is disabled ...`), then one line per secret (`Secret
  HTTP_CONNECTOR_SECRET_STRIPE may be sent to: api.stripe.com`, or `any allowed domain` / `any
  host` for `DISABLE ALLOWLIST`), or `Secrets: none`. It names variables, never values. Before that
  it checks every variable it reads and the connection to Temporal, and on any failure
  exits with one message, `The Outbound Connector can't start:`, listing all of them.
- Run a request end to end with the test caller (namespace `http-testcaller`), in two more
  terminals:

  ```bash
  go run ./testcaller/worker
  go run ./testcaller/starter                     # GET https://httpbin.org/get, prints the response
  go run ./testcaller/starter -url https://httpbin.org/status/503 -timeout 10m
  ```

  Flags: `-url`, `-method`, `-body`, `-timeout` (the Nexus operation's timeout; none by default).
- In activity mode, a request being retried is a standalone activity in the Outbound Connector's
  namespace, with ID `http-<Nexus request ID>`:

  ```bash
  temporal activity list --namespace connectors
  temporal activity describe --namespace connectors --activity-id <id>
  ```

  `describe` shows the attempt, the last failure with its type and HTTP response, and the next
  attempt time.
- In sync mode there is no activity. A request being retried is a pending Nexus operation on the
  caller's workflow: `temporal workflow describe --namespace <caller's> --workflow-id <id>` shows
  its attempt count and last attempt failure.
- A caller that never progresses usually means no worker is polling the caller's own task queue,
  or the endpoint doesn't exist (dev server restarted).

## Errors

Every failure is an `ApplicationError` whose `Type` is an `httpconnector.ErrorType*` constant;
callers find it with `errors.As`, in both modes. For an HTTP response, `Details` holds the
`RequestOutput`. The table's Retried column is activity mode.

| Type | Cause | Retried (activity mode) |
|---|---|---|
| `InvalidRequest` | Can't be made: bad URL, a caller timeout under one attempt + 10s, a host not in the allowed domains, a secret whose `_DOMAINS` list doesn't hold the host, invalid header name or value, two header names differing only in case, bad or missing key variable. Caught at start: `BAD_REQUEST` handler error with this as its cause, no activity. | No |
| `ClientError` | A status resending won't change: 4xx not listed below, 501, 505, 511, an unfollowed 3xx (including https → http), any other non-2xx; a redirect to a host not in the allowed domains (message `redirected to "<host>", which is not on the Outbound Connector's list of allowed domains`, details the 3xx with its `Location`); a body over 2 MiB; or a TLS certificate that doesn't verify. | No |
| `Transient` | 408, 409, 420, 421, 423, 424, 425, other 5xx, network errors, timeouts. | Backoff 5s×3 up to 5m (5s, 15s, 45s, 2m15s, 5m, …) |
| `RateLimited` | 429, or the key is in the rate-limit cache. | After the window, or a shorter `Retry-After` |

In sync mode, `HandlerError` wraps each in a Nexus handler error, with the `ApplicationError` as
its cause: `InvalidRequest` → `BAD_REQUEST` (not sent, not retried); any other non-retryable
(`ClientError`) → non-retryable `INTERNAL` with the message (e.g. `... returned status 404`);
`RateLimited` → retryable `RESOURCE_EXHAUSTED`; `Transient` → retryable `UNAVAILABLE`. The caller's
server retries the retryable ones; if they never succeed the caller gets a `TimeoutError`.

A request that breaks the contract (unknown field, unlisted method, no `url`) fails before the
operation runs: a `PayloadValidationError` when a Go caller encodes it, or a `BAD_REQUEST`
`unable to decode: Payload validation failed` handler error for raw JSON, which doesn't name the
field.

## Changing the code

### Commands

```bash
make clients    # generate Go, Python, TypeScript and Java callers into .build/clients/ (not committed)
make generate   # regenerate generated/httpapi from http.nexusrpc.yaml (downloads the pinned nexgen into .build/)
make docs       # regenerate docs/setup.md's tables of environment variables from setup/settings.go
make configui   # serve the setup page on http://localhost:8090
make test       # go test -race; includes testcaller's end-to-end test, which needs the temporal CLI
make lint       # golangci-lint
make version    # print version/version.go's Version, failing unless it is a valid release version
make ci         # version, vet, workflowcheck, lint, test
go test ./httpconnector -run TestRequest_429CachesKey -v   # single test
go test -short ./...                                           # skip the end-to-end test
```

### Rules for changes

- The contract is `http.nexusrpc.yaml`. After editing it, run `make generate` and commit
  `generated/httpapi`; CI fails if it is stale. Never edit generated code. The service and
  operation `fqn`s pin the wire names `HTTPService`/`request`; without them nexgen would derive
  `Request`. Keep them. Optional fields are pointers; `method` has a
  `MethodOrDefault()` accessor. The generated `MarshalJSON`/`UnmarshalJSON` validate against the
  contract.
- **A new environment variable goes in `setup/settings.go`**: a `settings.Define` with its help,
  default, required and check (a shared parse function from `settings`, such as `settings.Minutes`,
  where one fits), added to a section of `setup.Outbound`; read it with `.From(vals)` in
  `setup.Config` into a new `httpconnector.Config` field. `httpconnector` never imports `setup`.
  Then run `make docs`; a test fails while docs/setup.md is stale.
  Never read the environment directly (`os.Getenv`, `os.LookupEnv`, `os.Environ`, ...): only
  `nexus-connector-shared/settings/env.go` may, and its `nobypass_test.go` fails otherwise. A
  variable a library reads from the process's environment itself (such as `HTTPS_PROXY`) is listed
  with `External` (and `Aliases`, and `Mask` if part of it is secret); the setup page shows it
  read-only. Secrets a request names are read through `lookupSecret` (only variables starting
  with `SecretEnvPrefix`) from `HTTPActivities.env`.
- Outside the package, `cmd/outbound` and `testcaller` use only `Config`, `New`,
  `Register`, `HTTPActivities.Report`, the `ErrorType*` constants, `AllowedDomainsEnvVar` and
  (the end-to-end test) `ModeEnvVar` and `TaskQueueEnvVar`;
  `configui` uses `Config`, `New`, `HTTPActivities` (`Describe`, `CheckSecretsAllowed`,
  `Request`) and `SecretEnvPrefix`; `setup` uses the `*EnvVar` constants, `ParseDomains`,
  `ReadSecretDomains`, `DefaultAttemptTimeout`, `MinAttemptTimeout`, `ModeActivity`, `ModeSync` and
  `ParseMode`. Each of them builds the
  activities the same way: `setup.Outbound.Load(env)`, then `httpconnector.New(setup.Config(vals), env)`.
  `ApplyStatus`, `Send`, `RequestSync`, `HandlerError`, `Mode`, `HTTPActivities.Mode()`,
  `Validate`, `CheckDomain`, `ScheduleToClose`, `MaxDuration`, `ActivityOptions`, `RateLimitKey`,
  `InvalidRequestError`, `SecretEnvPrefix`, `SecretDomainsSuffix`, `CheckSecretDomains`, `RateLimitMinutesEnvVar`, `MaxDurationEnvVar`, `AttemptTimeoutEnvVar`, `AllowRedirectsEnvVar` and `DisableAllowlist` are
  exported on purpose, though only the package uses them: they are
  the Outbound Connector's API for code that registers or calls it differently (such as
  nexus-connector-openapi). Don't unexport them.
- `Register(w, a)` registers by `a.Mode()`: in activity mode the Nexus service and the `Request`
  activity, in sync mode only the Nexus service (a `nexus.NewSyncOperation` calling `RequestSync`).
  It uses the one `HTTPActivities` it is given for everything it registers, so one rate-limit cache
  is shared; `cmd/outbound` logs `Report` from that same
  instance. Keep that.
- A secret value must never enter the request, history, the rate-limit key, error messages, or
  logs. Any new place a response or error text reaches the caller goes through `redact` or
  `redactResponse`. Any new way for a request to name a secret must be added to
  `requestSecretVars`, so `CheckSecretDomains` checks it against the secret's `_DOMAINS` list.
- **Releases are made by the release workflows, never by hand**: don't push a `v*` tag or
  publish a draft release. To release, bump `Version` in `version/version.go` in a pull request,
  then follow [RELEASING.md](RELEASING.md).
- For a test that guards a fix, revert the fix and confirm the test fails before calling it done.
- **`nexus-connector-shared/` is the same in every Go connector repo** (apart from the module path).
  Change it only for something every connector needs, then copy it to the other repos with the
  create-nexus-connector skill's `scripts/sync-shared.sh` and run `make ci` in each. Code about
  HTTP never goes there. Its [README](nexus-connector-shared/README.md) lists the packages.

### How the code works

See [docs/how-it-works.md](docs/how-it-works.md) for the full package guide and the path of a
request through the code.

- `http.nexusrpc.yaml` — the contract; `generated/httpapi` is generated from it.
- `httpconnector/` — nearly all logic.
  - `http.go`: `TaskQueueEnvVar`; `Config` (including `TaskQueue` and `Mode`) and `New(cfg, env)`; `Register(w, a)`, which
    builds the Nexus operation inline for `a.Mode()`; `Send`, one HTTP attempt that needs no
    Temporal context (its logger is the activity's or the Nexus operation's, else slog's default);
    the `Request` activity, which is just `Send`; `ApplyStatus`, which turns a response's status into the result (clears or marks the
    rate-limit key, builds the typed error) and which a library caller also calls to remap a 2xx
    whose body says otherwise, in any context, so keep every status decision in it;
    `categorizeError()` (status → error type).
  - `sync.go`: `ModeEnvVar`, `Mode`, `ModeActivity`, `ModeSync`, `ParseMode`; `RequestSync(ctx,
    req)`, the sync operation's body: `Send` with a context ending `replyMargin` (1s) before the
    Nexus request's deadline, turning a miss into a retryable `Transient` that says to use activity
    mode; and `HandlerError(err)`, which maps `Send`'s errors to Nexus handler errors (see Errors).
    Both exported for library users such as nexus-connector-openapi.
  - `redact.go`: `redact` and `redactResponse`.
  - In activity mode, the operation validates first (`build` with `a.env`, as `Validate` does, then `CheckDomain`, then `ScheduleToClose` from
    the `operation-timeout` header) and returns a `BadRequest` handler error (cause: an
    `InvalidRequest` ApplicationError) without starting an activity. Otherwise it starts
    `Request` with `ActivityOptions(id, total)`. Activity ID is `"http-" + Nexus request ID`, so a
    retried Nexus start reaches the same activity.
  - `ActivityOptions` (a method, since it needs the setting): StartToClose `attemptTimeout`, from
    `AttemptTimeoutEnvVar` (default 60s, in `timeout.go`; each request's `http.Client` timeout is
    `requestTimeout()`, `requestMargin` 5s less);
    ScheduleToClose from `ScheduleToClose`; no attempt limit; policy backoff 5s×3 up to 5m, used
    by Transient errors and attempt timeouts.
  - `request.go`: `build`, in steps `parseURL`, `setQuery` (query parameters, a
    query API key, and the `username`/`apiKeyParam` check), `setHeaders` (headers, the
    variable any header names via `secretEnv`, which reads it from `a.env` through `lookupSecret`, basic or Bearer auth, `httpguts` validation). Also
    `secretHeaderVars` (header → variable, for every header whose value starts with the prefix),
    `Validate`, `apiKey`, `RateLimitKey`, `secrets(req)`.
  - `errors.go`: the `ErrorType*` constants. `transientError` leaves the delay to the retry
    policy; `rateLimitedError` sets `NextRetryDelay` to the rest of the window, or a 429's shorter
    `Retry-After` (ignored in sync mode, where the caller's server picks the delay). There is no
    loop in the activity or `RequestSync`.
  - `allowlist.go`: `AllowedDomainsEnvVar`, given to `New` as `Config.AllowedDomains` into `HTTPActivities.domains` (required; nil,
    from `DisableAllowlist`, = any host); `ParseDomains`, which checks a list for the variable and
    each secret's `_DOMAINS`; `CheckDomain`, a method because the list lives on `HTTPActivities`, called by the
    activity-mode operation and again by `Send` before sending. Matches the lower-cased host without port
    or trailing dot, exactly or as a subdomain at a dot boundary; an IP address, as entry or host,
    only exactly. Exclusions stay in the slice with their `Exclude` (`!`) prefix; `hostIn` refuses a
    host under any of them, whatever the order.
  - `timeout.go`: `MaxDurationEnvVar` (default 25h in `setup`, given to `New` as
    `Config.MaxDuration` into `HTTPActivities.maxTotal`, exported as `MaxDuration()`; there is
    always a maximum); `AttemptTimeoutEnvVar` with `DefaultAttemptTimeout`, `MinAttemptTimeout` and
    `requestMargin`, the attempt timeout's constants; and
    `ScheduleToClose(header)`, which is `deadline.ScheduleToClose` with the maximum and one attempt:
    no header → the maximum; else header − `deadline.CallbackMargin` (10s), capped at the maximum,
    or an error wrapping `deadline.ErrTooShort` if under one attempt, with a hint naming
    `AttemptTimeoutEnvVar`. The server rewrites the header at dispatch, so
    queue time is already subtracted.
  - `ratelimiter.go`: the `limiter`, owned by `HTTPActivities`. A 429 marks the key; while marked,
    `Send` fails with `RateLimited` without sending; a 2xx clears it; `mark` evicts expired
    entries. It takes an explicit `now`. `retryAfter` reads a 429's `Retry-After` (seconds or an
    HTTP date) and returns it if shorter than the window, else the window; `mark` holds the key
    that long. The window is `Config.RateLimitWindow`, read by `setup` with `settings.Minutes`
    (default 5m).
- `secretdomains.go`: `SecretDomainsSuffix`; `ReadSecretDomains(env.Environ())`, the secrets
  family's check in `setup`, given to `New` as `Config.SecretDomains`
  into `HTTPActivities.secretDomains` (secret variable → domains, nil = any allowed host; a
  variable not in it is sent nowhere), which reports every secret without a list and every list
  without a secret, naming variables only; `CheckSecretDomains`, called by the operation after
  `CheckDomain` and again by `Send`, which matches the host as `CheckDomain` does; and
  `requestSecretVars`; `CheckSecretsAllowed`, for the setup page, which reports a secret's domain
  outside the allowlist. `secretEnv` refuses a `_DOMAINS` variable as a secret. Redirects need no
  check of their own: secrets reach only the original host and its subdomains (see `redirect.go`),
  which the list holds since it holds the original host.
- Secrets: `redact` (in `redact.go`) replaces each secret from `secrets(req)` (including a header variable's
  credentials without the scheme, and the base64 `user:key` for basic auth) raw,
  URL-escaped, Go-quoted and JSON-escaped, in transport and body-read errors and, through
  `redactResponse`, in the response's status, headers and body.
  - `redirect.go`: `AllowRedirectsEnvVar`, given to `New` as `Config.AllowRedirects`, and
    `checkRedirect(secretHeaders)`, which returns the client's `CheckRedirect`. Off, it returns
    `http.ErrUseLastResponse` for every redirect, so the 3xx becomes a `ClientError` with its
    response. On, it is Go's default policy (10 redirects, re-enforced since setting `CheckRedirect`
    drops it) except that it doesn't follow https → http (`http.ErrUseLastResponse`); refuses a hop
    to a host `allowedHost` rejects with a `redirectNotAllowedError`, which `Send` turns into
    a non-retryable `ClientError` naming the host, with the 3xx's status and headers in its details;
    deletes `Referer` (Go sets it to the previous URL, query key included); and, once `leftSite`
    (any hop not the original host or a subdomain of it, sticky as in Go), deletes every header from
    `secretHeaderVars`. Go itself drops `Authorization` and `Cookie` there. Keep the two conditions
    in step: ours must strip whenever Go's does. Any new way the Outbound Connector puts a secret into a
    header must be added to `secretHeaderVars` so a redirect drops it.
- Non-2xx errors carry the `RequestOutput` in `Details`. A body over `maxResponseBytes`
  (2 MiB) is a `ClientError` without its response, whatever the status.
- `describe.go`: `Describe`, the allowlist and secret lines (also the setup page's), and `Report`,
  the startup report (`report.Format`: the settings with `report.Env` marking defaults,
  `NEXUS_TASK_QUEUE` first, `temporalclient.Section`, then the task queue, `modeLine` (how each call runs), and `Describe`'s
  lines).
- `setup/` — `settings.go`: `Outbound`, every variable the Outbound Connector reads, in sections,
  with the shared parse functions (`settings.Bool`, `settings.Minutes`, `settings.Required`) and the
  variable-specific ones (`parseAllowedDomains`, `parseAttemptTimeout`, `httpconnector.ParseMode`), `secretsFamily`
  (`HTTP_CONNECTOR_SECRET_<NAME>` with `<NAME>_DOMAINS`, checked by
  `httpconnector.ReadSecretDomains`), the Temporal and Network sections, and `Config(vals)`, which
  turns `Outbound.Load`'s values into an `httpconnector.Config`. `Load` reports every problem at
  once. The Temporal client options come from `temporalclient.Options` in `nexus-connector-shared`.
- `cmd/outbound` — the Outbound Connector's process. `main.go` holds only `main`, through
  `startup`: `startup.New`, `Config(err)` from `configFrom(env)` (in `config.go`: `setup.Outbound.Load`
  then `setup.Config`), `Temporal()`, `Problems()` (exit with every problem), `httpconnector.New`
  once, `worker.New` on `Config.TaskQueue`, `Register(w, connector)`, `connector.Report`, then `Ready(ctx)`
  (waits for the payload codec; `ErrStopped` means interrupted: stop quietly) before running the
  worker.
- `nexus-connector-shared/` (the same in every Go connector repo; see its README) — `settings`
  (`Program`, `Load(env)`, `Define`/`Typed`, `DefineFamily`/`TypedFamily`, `Env`, `Markdown` for the
  docs tables, `Temporal{...}.Section()`, `External` variables), `temporalclient` (`Options`:
  envconfig, no default namespace (an error when unset), then `codec.Apply`; `Section` for the report), `codec`
  (the payload codec: `Apply`, `WaitAtStartup`, `Describe`), `startup`, `report`, `deadline`,
  `configui` (the setup page), and test helpers (`test/codectest`, `test/configuitest`,
  `test/encryption`).
- `configui/` — the setup page, never imported by the Outbound Connector. The page is
  `nexus-connector-shared/configui` (it renders only from `/api/settings`; its own tests use
  made-up programs); this repo's `main.go` runs it and `connector.go` lists this repo's program,
  test fields and `checkOutbound`, which runs `Request` once in the SDK's test
  activity environment. A test runs against `settings.Map` built from the process's environment with
  the page's values in place of every variable `setup.Outbound` owns; nothing calls `os.Setenv`. External
  variables (the proxies) come from the process's environment only: the page shows them read-only,
  masked, and `/api/test` refuses them. The page shows what the Temporal profile file sets
  (with envconfig's loader), and the Temporal check says which profile it read. configui must not
  make its own client (`TestNoOwnClient`): its checks go through `setup.Outbound.Load` and
  `httpconnector.New`.
- `testcaller/` — test only: `CallerWorkflow(req, timeout)` (the Nexus operation timeout; 0 for
  none), a worker, a starter, and the end-to-end tests. `ClientOptions` (worker and starter)
  encrypts with the demo codec when `DEMO_ENCRYPTION_KEY` is set, in a block marked
  `BEGIN ENCRYPTION (optional)` / `END ENCRYPTION (optional)`, plus an import marked
  `ENCRYPTION (optional)`; deleting them leaves working code.
- `nexus-connector-shared/test/encryption/` — test only: the demo AES-GCM codec
  (`DEMO_ENCRYPTION_KEY`) and `codecserver`
  (`go run ./nexus-connector-shared/test/encryption/codecserver`, http://localhost:8089).

### Tests

See [docs/testing.md](docs/testing.md) for how to run the test workflow and the test suites.

- `httpconnector/` — `Request` in the SDK's activity test environment against `httptest`
  servers (helpers `runRequest`, `appErr`, `countingServer`), plus `Validate` and
  `categorizeError`. `sync_test.go`: `Send` with no activity context, `HandlerError`'s mapping,
  `RequestSync` stopping before the request's deadline, and `ParseMode`. The limiter takes an explicit `now` (`ratelimiter_test.go`). Tests use
  `newWithWindow(testWindow)` (in `http_test.go`, which calls `New` with a `Config`) rather than
  the environment variables; it allows no secret anywhere,
  so tests that send secrets but aren't about their domains wrap it in `anySecretHost`.
  `secretdomains_test.go` tries to send secrets to hosts their lists don't hold.
- `setup/` — each variable's parse function and default (`TestConfig_Defaults` asserts the
  default limit, 25h, and attempt, 60s), every problem reported at once, and that `Config` reads
  only the env it is given.
- `nexus-connector-shared/` — its own tests, including `settings/nobypass_test.go`, which parses
  every non-test Go file and fails on a direct environment read outside `settings/env.go`, and the
  setup page's generic tests (local only, bad requests, the profile file, external variables).
- `configui/` — the settings JSON (every variable in order, secrets only as set or not, external
  variables masked), the proxy variables refused, the Settings check matching `setup.Outbound.Load`'s error line for
  line, a test request with a typed and a kept secret that never come back, the Temporal check
  against a dev server (skipped with `-short`), and `TestNoOwnClient`. `configui/gendocs` fails if docs/setup.md is stale.
- `testcaller/e2e_test.go` — starts a dev server with the `temporal` CLI (skipped if it isn't on
  the PATH, or with `-short`), creates both namespaces and the endpoint, runs both workers
  in-process, and runs `CallerWorkflow` against `httptest` servers: success, a retried 503,
  retries stopping before a 15s caller timeout with the Outbound Connector's error, a caller timeout too
  short for one attempt rejected at start, a 404 `ClientError` with its response, an
  `InvalidRequest`, a domain not allowed, and a secret sent outside its `_DOMAINS` list, all
  rejected at start, and a secret sent within its list. It sets the allowed domains to
  `127.0.0.1`. `startDevServer` does the setup both tests share. `TestEndToEnd_EncryptedRequest`
  gives the Outbound Connector's client `temporalclient.Options` with `codectest.Server` (an
  `httptest` server for the demo codec) and the caller `codectest.WithDemoCodec`, then checks with
  `codectest.RequireEncrypted` that the Nexus
  operation's and the activity's input and result are stored encrypted. `TestEndToEnd_Sync` runs
  the Outbound Connector with `HTTP_CONNECTOR_MODE=sync`: success with no activity (no started
  event, none in `ListActivities`), a 503 retried by the caller's server, a 404 `ClientError` with
  its response not retried, an `InvalidRequest` as `BAD_REQUEST`, and an endpoint too slow for one
  request retried until the caller's `TimeoutError`, with the reason on the pending operation.
