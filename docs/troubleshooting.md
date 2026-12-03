# Troubleshooting

Common errors, their causes, and fixes.

## Worker fails to start

**`set TEMPORAL_NAMESPACE: the namespace the program runs in (or set namespace in the Temporal profile file)`** or **`set NEXUS_TASK_QUEUE: ...`**: the Outbound Connector's namespace and task queue have no default, so a missing one can't send its work to another deployment. Set both to the namespace and task queue the Nexus endpoint targets, such as `connectors` and `nexus-connector-http`.

**`HTTP_CONNECTOR_RATE_LIMIT_MINUTES must be a whole number of minutes, at least 1, not "..."`** (or `MAX_DURATION_MINUTES`): the value must be a whole number of minutes, at least 1. Any other value (a float, a string, 0) causes the Outbound Connector to exit before logging `Starting worker`.

**`HTTP_CONNECTOR_MODE must be "activity" or "sync", not "..."`**: set it to `activity` (the default) or `sync`, in any case, or leave it unset.

**`set HTTP_CONNECTOR_ALLOWED_DOMAINS: ...`**: the variable is unset or empty. Set it to the comma-separated domains the Outbound Connector may call, or to `DISABLE ALLOWLIST` to allow any host. See [Usage — allowed domains](usage.md#allowed-domains).

**`HTTP_CONNECTOR_SECRET_X needs HTTP_CONNECTOR_SECRET_X_DOMAINS`**: every secret variable needs a list of the hosts it may be sent to. Set `HTTP_CONNECTOR_SECRET_X_DOMAINS`, such as `api.example.com`. See [Usage — API keys and secrets](usage.md#api-keys-and-secrets).

**`HTTP_CONNECTOR_SECRET_X_DOMAIN looks like a misspelling of HTTP_CONNECTOR_SECRET_X_DOMAINS`**: a list's name ends in `_DOMAINS`, plural. Rename the variable.

**`HTTP_CONNECTOR_SECRET_X_DOMAINS must be a comma-separated list of domains ...; entry N isn't a domain: ...`**: the reason says what is wrong with that entry, such as a scheme (`https://`), a port, a path, a wildcard, a single label like `localhost`, or a partial IPv4 address. A secret's list doesn't quote the entry, in case a secret was put there by mistake; a reason about characters other than letters, digits, hyphens and dots usually means exactly that.

**`HTTP_CONNECTOR_SECRET_X_DOMAINS is set, but HTTP_CONNECTOR_SECRET_X, the secret it is for, is unset or empty`**: the list's name doesn't match a secret. Check the spelling of both, and that the secret is exported in the Outbound Connector's environment.

**`invalid domain in HTTP_CONNECTOR_ALLOWED_DOMAINS`**: each entry must be a bare domain of at least two labels, with no scheme, port, path, or wildcard — for example `api.stripe.com`, not `https://api.stripe.com`, `*.stripe.com`, or `com`. An empty entry (a trailing comma) also fails.

## Every call fails at once

**`handler error (BAD_REQUEST)`** with the Outbound Connector logging `completion callbacks are not enabled for this namespace`: the Outbound Connector runs in activity mode (the default), and its namespace was not started with `activity.enableCallbacks=true`. Restart the dev server with that flag and recreate the endpoint. On Temporal Cloud, confirm with Temporal support that this feature is enabled for your namespace. Or, for fast calls, set `HTTP_CONNECTOR_MODE=sync`, which needs no activity (see [Errors — activity or sync mode](errors.md#activity-or-sync-mode)).

**`unable to decode: Payload validation failed`**: the request JSON does not match the contract. Missing `url`, an unknown field, or a method that is not in the allowed list (see [Usage — options](usage.md#options)). A Go caller using `generated/httpapi` gets a `PayloadValidationError` with field-level details.

**`scheme must be http or https`**: the URL uses a scheme the Outbound Connector does not support, such as `ftp://`.

**`HTTP_CONNECTOR_SECRET_X may not be sent to "..."`**: the request names a secret, as `apiKeyEnvVar` or a header's value, whose `_DOMAINS` list doesn't include the URL's host. Add the host to `HTTP_CONNECTOR_SECRET_X_DOMAINS` if the secret belongs there, or use the right secret for that host.

**`domain "..." is not on the Outbound Connector's list of allowed domains`**: `HTTP_CONNECTOR_ALLOWED_DOMAINS` is set and the request URL's host is not on it. Add the domain to the list, or set the variable to `DISABLE ALLOWLIST`. See [Usage — allowed domains](usage.md#allowed-domains).

## Calls never make progress

A workflow that never advances past the Nexus operation usually means one of:

- **The Outbound Connector is not polling.** Check that `go run ./cmd/outbound` is still running and connected to the namespace and task queue the endpoint targets (`TEMPORAL_NAMESPACE` and `NEXUS_TASK_QUEUE`; the startup log's `Starting worker on namespace ..., task queue ...` line shows both).
- **The endpoint does not exist.** The dev server keeps endpoints in memory. If you restarted it, recreate the endpoint (step 2 of [Setup](setup.md)).
- **The caller's worker is not polling.** The caller workflow is stuck, not the Outbound Connector. Check that the caller's worker is running.

## Calls fail after retrying

**`Transient: ... returned status 503`** (or similar 5xx): the target server is returning errors. The Outbound Connector retried until shortly before the caller's timeout. See [Errors — timeouts](errors.md#timeouts) to understand when retries stop.

**`RateLimited`**: the target server returned 429. The Outbound Connector waited for the rate-limit window (`HTTP_CONNECTOR_RATE_LIMIT_MINUTES`, default 5 minutes) but the caller's timeout ran out before another window fit. Increase the caller's `ScheduleToCloseTimeout` or reduce the rate-limit window.

**`ClientError: ... returned status 301`** (or 302, 303, 307, 308): redirects are off by default. Request the URL in the error details' `Location` directly, or set `HTTP_CONNECTOR_ALLOW_REDIRECTS=true` on the Outbound Connector. See [Usage — redirects](usage.md#redirects).

**`ClientError: ... redirected to "...", which is not on the Outbound Connector's list of allowed domains`**: a redirect took the request to a host not in `HTTP_CONNECTOR_ALLOWED_DOMAINS`. The redirect target host must be added to the list if the redirect is expected. See [Usage — allowed domains](usage.md#allowed-domains).

**`ClientError: ... TLS certificate`**: the target server's certificate did not verify. The Outbound Connector treats this as a non-retryable error. Check that the URL is correct and the server's certificate is valid.

## A sync-mode call times out with no HTTP error

**`operation timed out (type: ScheduleToClose)`**, a `TimeoutError` rather than one of the Outbound Connector's error types: with `HTTP_CONNECTOR_MODE=sync`, each attempt failed with a retryable error and the caller's Temporal server retried until the caller's Nexus operation timed out. In sync mode the caller gets only the timeout, not the last error.

To find the reason, describe the caller's workflow while it is still retrying:

```bash
temporal workflow describe --namespace <caller's namespace> --workflow-id <id>
```

The pending Nexus operation shows its attempt count and last attempt failure. If that failure is `no response before the Nexus request's deadline`, the endpoint is too slow for sync mode: each call must finish within one Nexus request, about 10 seconds. Set `HTTP_CONNECTOR_MODE=activity` on the Outbound Connector (and `activity.enableCallbacks=true` on its namespace) for slow endpoints. If it is a `Transient` or `RateLimited` error, the endpoint is failing or rate limiting; activity mode would return that error to the caller instead of a timeout. See [Errors — activity or sync mode](errors.md#activity-or-sync-mode).

## Response body is `[REDACTED]`

The Outbound Connector redacts secrets from responses to prevent them from reaching workflow history. If the target server echoes a secret value back (some APIs do, including httpbin), every occurrence is replaced with `[REDACTED]`. This is intentional. Base64-encoded secrets are not caught. See [Usage — API keys and secrets](usage.md#api-keys-and-secrets).

## Relevant documentation

- [Temporal Nexus](https://docs.temporal.io/nexus) — Nexus concepts, endpoints, and security.
- [Temporal dynamic config](https://docs.temporal.io/references/dynamic-configuration) — `activity.enableCallbacks` and other server config values.
- [Temporal SDK envconfig](https://pkg.go.dev/go.temporal.io/sdk/contrib/envconfig) — `TEMPORAL_*` environment variables.
- [Typed clients](clients.md) — generating clients for this Outbound Connector with nexgen.
