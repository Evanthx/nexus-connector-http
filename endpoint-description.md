# Outbound HTTP Connector

Makes an outbound HTTP request on behalf of a caller in another namespace. The `HTTPService`
service has one operation, `request`. It takes a description of the request (URL, method,
headers, query parameters, body; an API key by the name of its `HTTP_CONNECTOR_SECRET_*`
variable in a header or query parameter value, never the key) and returns the response (status, headers, body).

Failures are `ApplicationError`s with an empty type. Their one detail is a `RequestOutput`: the
response, or `statusCode` 0 when no response was received. `NonRetryable` failures (such as a 404)
are final; the others (5xx, network errors, timeouts, 429) are retried until 10 seconds before your
Nexus operation times out, then the operation fails with the last error. With no timeout, or a
longer one, retries stop after the Outbound Connector's maximum (25 hours by default). A request
that can't be made, or a timeout too short for one attempt plus those 10 seconds, is rejected when
the operation starts with a `BAD_REQUEST` handler error.
