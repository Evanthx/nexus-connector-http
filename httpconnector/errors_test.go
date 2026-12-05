package httpconnector

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-http/generated/httpapi"
)

// Every kind of failure is an ApplicationError with an empty Type, classified only by
// NonRetryable and NextRetryDelay, with exactly one detail: a RequestOutput holding the response,
// or StatusCode 0 when no response was received.
func TestErrors_EmptyTypeAndOneRequestOutput(t *testing.T) {
	hang := func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	partial := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()

	for _, tc := range []struct {
		name       string
		handler    http.HandlerFunc // nil: no server
		url        string           // when handler is nil
		setup      func(a *HTTPActivities, req httpapi.RequestInput)
		remap      int // when non-zero, a 2xx is remapped to this status with ApplyStatus
		wantKind   failureKind
		wantStatus int64
	}{
		{name: "invalid request", url: "ftp://x.test", wantKind: kindFinal},
		{
			name: "rate limited by the cache", handler: func(http.ResponseWriter, *http.Request) {},
			setup: func(a *HTTPActivities, req httpapi.RequestInput) {
				a.lim.mark(RateLimitKey(req), time.Now(), a.lim.ttl)
			},
			wantKind: kindRateLimited,
		},
		{name: "429", handler: statusHandler(http.StatusTooManyRequests), wantKind: kindRateLimited, wantStatus: 429},
		{name: "404", handler: statusHandler(http.StatusNotFound), wantKind: kindFinal, wantStatus: 404},
		{name: "503", handler: statusHandler(http.StatusServiceUnavailable), wantKind: kindRetry, wantStatus: 503},
		{name: "2xx remapped to 503", handler: statusHandler(http.StatusOK), remap: 503, wantKind: kindRetry, wantStatus: 200},
		{name: "network failure", url: closed.URL, wantKind: kindRetry},
		{name: "no response in time", handler: hang, wantKind: kindRetry},
		{name: "body not finished in time", handler: partial, wantKind: kindRetry, wantStatus: 200},
		{name: "body over the limit", handler: func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, strings.Repeat("x", maxResponseBytes+1))
		}, wantKind: kindFinal, wantStatus: 200},
		{name: "unfollowed redirect", handler: statusHandler(http.StatusFound), wantKind: kindFinal, wantStatus: 302},
		{
			name: "too many redirects", handler: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "/again", http.StatusFound)
			},
			setup:    func(a *HTTPActivities, _ httpapi.RequestInput) { a.allowRedirects = true },
			wantKind: kindRetry, wantStatus: 302,
		},
		{
			name: "redirect off the allowlist", handler: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "http://localhost/elsewhere", http.StatusFound)
			},
			setup: func(a *HTTPActivities, _ httpapi.RequestInput) {
				a.allowRedirects = true
				a.domains = []string{"127.0.0.1"}
			},
			wantKind: kindFinal, wantStatus: 302,
		},
		{
			name: "unparseable redirect", handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", "/%zz")
				w.WriteHeader(http.StatusFound)
			},
			setup:      func(a *HTTPActivities, _ httpapi.RequestInput) { a.allowRedirects = true },
			wantKind:   kindFinal,
			wantStatus: http.StatusFound,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			url := tc.url
			if tc.handler != nil {
				srv := httptest.NewServer(tc.handler)
				t.Cleanup(srv.Close)
				url = srv.URL
			}
			a := shortRequests(newWithWindow(testWindow))
			req := httpapi.RequestInput{URL: url}
			if tc.setup != nil {
				tc.setup(a, req)
			}
			var err error
			if tc.remap != 0 {
				err = runRemapped(t, a, req, tc.remap)
			} else {
				_, err = runRequest(t, a, req)
			}
			out := requireKind(t, tc.wantKind, appErr(t, err))
			require.Equal(t, tc.wantStatus, out.StatusCode)
		})
	}

	// A TLS certificate that doesn't verify: no response.
	tlsSrv := httptest.NewTLSServer(http.NotFoundHandler())
	defer tlsSrv.Close()
	_, err := runRequest(t, newWithWindow(testWindow), httpapi.RequestInput{URL: tlsSrv.URL})
	require.Zero(t, requireKind(t, kindFinal, appErr(t, err)).StatusCode)

	// The cause of the request operation's BAD_REQUEST handler error (see Register).
	ae := appErr(t, InvalidRequestError(errors.New("bad")))
	require.Equal(t, httpapi.RequestOutput{}, requireKind(t, kindFinal, ae))
}

// statusHandler answers every request with status.
func statusHandler(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }
}
