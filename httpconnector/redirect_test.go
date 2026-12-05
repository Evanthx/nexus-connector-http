package httpconnector

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-http/generated/httpapi"
)

// By default no redirect is followed, even to the same host: the 3xx fails, not retried, with
// its response, and its target never gets the request.
func TestRequest_RedirectsOffByDefault(t *testing.T) {
	target, hits := countingServer(t, http.StatusOK, "ok")
	srv := redirectingServer(t, target.URL+"/landing")

	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: srv.URL})
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.True(t, ae.NonRetryable())
	var out httpapi.RequestOutput
	require.NoError(t, ae.Details(&out))
	require.Equal(t, int64(http.StatusFound), out.StatusCode)
	require.Equal(t, []string{target.URL + "/landing"}, out.Headers.AdditionalProperties["Location"])
	require.Zero(t, hits.Load())
}

// Any header, not only Authorization, can name a secret variable: the variable's value is sent,
// and an echo of it is redacted. An unset variable fails, not retried, without sending.
func TestRequest_HeaderNamesSecret(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, "got "+r.Header.Get("X-Api-Key"))
	}))
	defer srv.Close()

	_, err := runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:     srv.URL,
		Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"x-api-key": testSecretVar}},
	})
	var out httpapi.RequestOutput
	require.NoError(t, appErr(t, err).Details(&out))
	require.Equal(t, "got [REDACTED]", out.Body, "the secret was sent, and its echo redacted")

	_, err = runRequest(t, anySecretHost(newWithWindow(testWindow)), httpapi.RequestInput{
		URL:     srv.URL,
		Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"X-Api-Key": SecretEnvPrefix + "UNSET"}},
	})
	ae := appErr(t, err)
	requireKind(t, kindFinal, ae)
	require.Contains(t, ae.Message(), SecretEnvPrefix+"UNSET")
}

// sent is what a server saw of one request.
type sent struct {
	path, apiKey, authorization, referer, literal string
}

// recordingServer records every request it gets on ch and answers 200.
func recordingServer(t *testing.T, ch chan<- sent) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ch <- sent{r.URL.Path, r.Header.Get("X-Api-Key"), r.Header.Get("Authorization"), r.Header.Get("Referer"), r.Header.Get("X-Literal")}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// With redirects on, a redirect within the original host keeps the secret headers, and one that
// leaves it drops them, as Go drops Authorization. Referer, which would carry a query API key, is
// never sent; a header with a literal value is.
func TestRequest_RedirectDropsSecretsOffSite(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	t.Setenv(SecretEnvPrefix+"AUTH", "t0ken")
	got := make(chan sent, 1)
	target := recordingServer(t, got)
	onSite := target.URL + "/landing"
	// target listens on 127.0.0.1; "localhost" reaches it as a different host.
	offSite := strings.Replace(target.URL, "127.0.0.1", "localhost", 1) + "/landing"

	for _, tc := range []struct {
		name   string
		target string
		keep   bool
	}{{"same host", onSite, true}, {"other host", offSite, false}} {
		t.Run(tc.name, func(t *testing.T) {
			a := anySecretHost(newWithWindow(testWindow))
			a.allowRedirects = true
			_, err := runRequest(t, a, httpapi.RequestInput{
				URL:         redirectingServer(t, tc.target).URL,
				QueryParams: query("key", testSecretVar),
				Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{
					"X-Api-Key":     "key=" + testSecretVar,
					"Authorization": "Bearer " + SecretEnvPrefix + "AUTH",
					"X-Literal":     "plain",
				}},
			})
			require.NoError(t, err)
			s := <-got
			require.Equal(t, "/landing", s.path)
			require.Empty(t, s.referer)
			require.Equal(t, "plain", s.literal)
			if tc.keep {
				require.Equal(t, sent{"/landing", "key=s3cr3t", "Bearer t0ken", "", "plain"}, s)
			} else {
				require.Equal(t, sent{"/landing", "", "", "", "plain"}, s)
			}
		})
	}
}

// Once a redirect has left the original host, a later redirect back doesn't restore the secret
// headers, as with Go's own Authorization.
func TestRequest_RedirectBackDoesNotRestoreSecrets(t *testing.T) {
	t.Setenv(testSecretVar, "s3cr3t")
	got := make(chan sent, 1)
	target := recordingServer(t, got)
	bounce := redirectingServer(t, target.URL+"/landing") // on 127.0.0.1
	offSite := strings.Replace(bounce.URL, "127.0.0.1", "localhost", 1)
	a := anySecretHost(newWithWindow(testWindow))
	a.allowRedirects = true

	_, err := runRequest(t, a, httpapi.RequestInput{
		URL:     redirectingServer(t, offSite).URL,
		Headers: &httpapi.RequestInputHeaders{AdditionalProperties: map[string]string{"X-Api-Key": testSecretVar}},
	})
	require.NoError(t, err)
	require.Equal(t, sent{path: "/landing"}, <-got)
}

// A redirect that stays within the original host keeps a secret header only if the redirect's host
// is on the secret's _DOMAINS list: an exclusion there (a subdomain of the original host the global
// allowlist allows) drops it, while other secrets' headers go on.
func TestCheckRedirect_SecretsListDecidesOnSite(t *testing.T) {
	a := newWithWindow(testWindow)
	a.allowRedirects = true
	auth := SecretEnvPrefix + "AUTH"
	a.secretDomains[auth] = []string{"example.com", "!evil.api.example.com"}
	a.secretDomains[testSecretVar] = []string{"example.com"}
	policy := a.checkRedirect(secretHeaders(httpapi.RequestInput{URL: "https://api.example.com/", Headers: headers(map[string]string{
		"Authorization": "Bearer " + auth, "X-Api-Key": testSecretVar,
	})}))
	via := []*http.Request{httptest.NewRequest(http.MethodGet, "https://api.example.com/", nil)}
	for target, keepAuth := range map[string]bool{"https://evil.api.example.com/": false, "https://ok.api.example.com/": true} {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Authorization", "Bearer t0ken")
		req.Header.Set("X-Api-Key", "s3cr3t")
		require.NoError(t, policy(req, via), target)
		require.Equal(t, keepAuth, req.Header.Get("Authorization") != "", target)
		require.Equal(t, "s3cr3t", req.Header.Get("X-Api-Key"), target)
	}
}

// A 3xx whose Location can't be parsed is the response, as a redirect not followed is: final, with
// its Location, and sent once. Go's client would instead fail before the redirect policy runs, and
// that error would be retried, sending a write the server already received again.
func TestRequest_BadLocationIsFinal(t *testing.T) {
	for _, allow := range []bool{false, true} {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Location", "/%zz")
			w.WriteHeader(http.StatusFound)
		}))
		a := newWithWindow(testWindow)
		a.allowRedirects = allow
		_, err := runRequest(t, a, httpapi.RequestInput{URL: srv.URL, Method: new(httpapi.RequestInputMethodPost), Body: new("x")})
		srv.Close()
		ae := appErr(t, err)
		requireKind(t, kindFinal, ae)
		var out httpapi.RequestOutput
		require.NoError(t, ae.Details(&out))
		require.Equal(t, int64(http.StatusFound), out.StatusCode, "allowRedirects=%v", allow)
		require.Equal(t, []string{"/%zz"}, out.Headers.AdditionalProperties["Location"], "allowRedirects=%v", allow)
		require.Equal(t, int32(1), hits.Load())
	}
}
