package httpclient

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-http/generated/httpapi"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
)

const secret = "HTTP_CONNECTOR_SECRET_STRIPE"

// testLogger discards what it is given.
var testLogger = log.NewStructuredLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

// An Authorization header passes only if it names a secret; basic auth is decoded to the plain
// form the Outbound Connector fills in.
func TestAuthorization(t *testing.T) {
	basic := func(user, pass string) string {
		return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
	}
	for v, want := range map[string]string{
		secret:                "" + secret,
		"Bearer " + secret:    "Bearer " + secret,
		"Token " + secret:     "Token " + secret,
		basic("bob", secret):  "Basic bob:" + secret,
		"Basic bob:" + secret: "Basic bob:" + secret,
	} {
		got, err := authorization(v)
		require.NoError(t, err, v)
		require.Equal(t, want, got, v)
	}
	// A name in the wrong case is refused as a misspelling, not as a credential.
	_, err := authorization("Bearer http_connector_secret_stripe")
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), `write it as "HTTP_CONNECTOR_SECRET_STRIPE"`)

	for _, v := range []string{"Bearer sk_live_123", basic("bob", "pw"), "Basic not-base64", ""} {
		_, err := authorization(v)
		var appErr *temporal.ApplicationError
		require.ErrorAs(t, err, &appErr, v)
		require.True(t, appErr.NonRetryable())
		require.Contains(t, appErr.Message(), "would be stored in workflow history and visible to anyone who can read it")
		require.Contains(t, appErr.Message(), "Set the API key to the name of an HTTP_CONNECTOR_SECRET_* variable")
		require.NotContains(t, appErr.Message(), "sk_live_123")
	}
}

// A request is turned into the connector's input: method, URL, headers (repeated ones joined) and
// the body as a string.
func TestToInput(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://api.example.com/items?a=b", strings.NewReader(`{"x":1}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Add("Accept", "text/plain")
	req.Header.Add("Accept", "application/json")
	req.SetBasicAuth("bob", secret)

	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, httpapi.RequestInput{
		URL:    "https://api.example.com/items?a=b",
		Method: new(httpapi.RequestInputMethodPost),
		Body:   new(`{"x":1}`),
		Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
			"Content-Type":  "application/json",
			"Accept":        "text/plain, application/json",
			"Authorization": "Basic bob:" + secret,
		}},
	}, in)
}

// A request whose body isn't text, or whose Authorization header holds a credential, fails from
// the client before anything starts: New's client is nil here, so starting would panic.
func TestRejectedBeforeStarting(t *testing.T) {
	hc := New(nil, "http-endpoint")

	_, err := hc.Post("https://api.example.com/upload", "application/octet-stream", bytes.NewReader([]byte{0xff, 0xfe, 0x00}))
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), "the request body isn't text (UTF-8)")

	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer sk_live_123")
	_, err = hc.Do(req)
	require.ErrorAs(t, err, &appErr)
	require.Contains(t, appErr.Message(), "would be stored in workflow history")
}

// A failure with a non-2xx response is that response, as http.Client returns one; any other
// failure is an error.
func TestResult(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	failure := func(out httpapi.RequestOutput) error {
		return temporal.NewApplicationErrorWithOptions("failed", "", temporal.ApplicationErrorOptions{NonRetryable: true, Details: []any{out}})
	}
	notFound := httpapi.RequestOutput{
		StatusCode: 404, Status: "404 Not Found", Body: "no such item",
		Headers: httpapi.RequestOutputHeaders{AdditionalProperties: map[string][]string{"Content-Type": {"text/plain"}}},
	}

	for name, err := range map[string]error{"success": nil, "final HTTP failure": failure(notFound)} {
		out := notFound
		if err != nil {
			out = httpapi.RequestOutput{} // the response comes from the error's detail
		}
		resp, rerr := result(req, out, err)
		require.NoError(t, rerr, name)
		require.Equal(t, 404, resp.StatusCode)
		require.Equal(t, "404 Not Found", resp.Status)
		require.Equal(t, "text/plain", resp.Header.Get("Content-Type"))
		body, _ := io.ReadAll(resp.Body)
		require.Equal(t, "no such item", string(body))
	}

	for name, err := range map[string]error{
		"no response":                     failure(httpapi.RequestOutput{}),
		"a 2xx that couldn't be returned": failure(httpapi.RequestOutput{StatusCode: 200, Status: "200 OK"}),
		"not an ApplicationError":         errors.New("connection refused"),
	} {
		resp, rerr := result(req, httpapi.RequestOutput{}, err)
		require.Nil(t, resp, name)
		require.Equal(t, err, rerr, name)
	}
}

// A query parameter that names a secret goes in the input's query parameters, where the Outbound
// Connector fills it in; it never searches the URL. The rest of the query stays in the URL.
func TestToInput_SecretInQuery(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/x?a=b&api_key="+secret, nil)
	require.NoError(t, err)
	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x?a=b", in.URL)
	require.Equal(t, &httpapi.RequestInputQueryParams{AdditionalProperties: map[string]string{"api_key": secret}}, in.QueryParams)

	// A percent-encoded name is found in the decoded value, and moves too.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?a=b&api_key=HTTP%5FCONNECTOR%5FSECRET%5FSTRIPE", nil)
	require.NoError(t, err)
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x?a=b", in.URL)
	require.Equal(t, secret, in.QueryParams.AdditionalProperties["api_key"])

	// A query that names no secret is left exactly as it was, unencoded order and all.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?z=1&a=%41", nil)
	require.NoError(t, err)
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x?z=1&a=%41", in.URL)
	require.Nil(t, in.QueryParams)

	// A name in the wrong case moves too, so the Outbound Connector refuses it rather than sending
	// it as it is in the URL.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?api_key=http_connector_secret_stripe", nil)
	require.NoError(t, err)
	in, err = toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "https://api.example.com/x", in.URL)
	require.Equal(t, "http_connector_secret_stripe", in.QueryParams.AdditionalProperties["api_key"])

	// The input holds one value per parameter, so a repeated one that names a secret can't be sent.
	req, err = http.NewRequest(http.MethodGet, "https://api.example.com/x?api_key="+secret+"&api_key=2", nil)
	require.NoError(t, err)
	_, err = toInput(req, testLogger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), `query parameter "api_key" is repeated`)
}

// A URL with a user name or password fails before anything starts: the input would carry the
// credential into workflow history, and the Outbound Connector's client would send it as basic auth.
func TestToInput_URLUserinfoRefused(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://bob:pw-never-shown@api.example.com/items", nil)
	require.NoError(t, err)
	_, err = toInput(req, testLogger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.True(t, appErr.NonRetryable())
	require.Contains(t, appErr.Message(), "has a user name or password in it")
	require.NotContains(t, appErr.Message(), "pw-never-shown")
}

// The Authorization check finds the header whatever its key's case: req.Header can hold a key that
// isn't canonical, which would otherwise carry a credential into workflow history.
func TestToInput_AuthorizationAnyCase(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://api.example.com/items", nil)
	require.NoError(t, err)
	req.Header["authorization"] = []string{"Bearer sk_live_123"}
	_, err = toInput(req, testLogger)
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Contains(t, appErr.Message(), "would be stored in workflow history")

	req.Header["authorization"] = []string{"Basic " + base64.StdEncoding.EncodeToString([]byte("bob:"+secret))}
	in, err := toInput(req, testLogger)
	require.NoError(t, err)
	require.Equal(t, "Basic bob:"+secret, in.Headers.AdditionalProperties["authorization"])
}
