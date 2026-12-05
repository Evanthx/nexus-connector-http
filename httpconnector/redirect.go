package httpconnector

import (
	"fmt"
	"net/http"
	"slices"
)

// AllowRedirectsEnvVar names the environment variable on the Outbound Connector that decides whether
// requests follow redirects: true or false (any value strconv.ParseBool accepts). Unset or empty,
// they don't, even within the same host, and a 3xx fails, not retried, with its response, so
// the caller can see its Location. When true, see checkRedirect.
const AllowRedirectsEnvVar = "HTTP_CONNECTOR_ALLOW_REDIRECTS"

// checkRedirect returns the http.Client CheckRedirect policy for a request whose secretHeaders,
// from secretHeaders (each header to the secret variables it names), were filled from the
// Outbound Connector's secret variables.
//
// Unless AllowRedirectsEnvVar is true, no redirect is followed: Request gets the 3xx itself as
// the response, which fails, not retried. Otherwise it is http.Client's default policy (at
// most 10 redirects, enforced here because setting CheckRedirect replaces it), except:
//
//   - A redirect from https to http isn't followed: http.Client alone would follow it and send
//     the Authorization header in plaintext. The 3xx fails, as above.
//   - A redirect to a host that isn't an allowed domain (AllowedDomainsEnvVar) isn't followed, so
//     an allowed site can't send the request elsewhere. It fails with a redirectNotAllowedError,
//     which Send turns into a non-retryable error naming the host.
//   - Referer is never sent: http.Client sets it to the previous URL, query included, which would
//     carry a key in a query parameter to the next host.
//   - Once a redirect leaves the original host and its subdomains, the secret headers are dropped
//     too, as http.Client itself drops Authorization and Cookie (see leftSite). Headers the caller
//     set to a literal value are sent on, as http.Client does.
//   - A secret header is also dropped on a redirect to a host one of its secrets' _DOMAINS lists
//     doesn't allow, such as a subdomain of the original host the list excludes: the request was
//     checked against the lists (CheckSecretDomains), so every host the secret reaches must be too.
func (a *HTTPActivities) checkRedirect(secretHeaders map[string][]string) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if !a.allowRedirects {
			return http.ErrUseLastResponse
		}
		if len(via) >= maxRedirects {
			return fmt.Errorf("stopped after %d redirects", maxRedirects)
		}
		if via[len(via)-1].URL.Scheme == "https" && req.URL.Scheme != "https" {
			return http.ErrUseLastResponse
		}
		if host := normalHost(req.URL.Hostname()); !a.allowedHost(host) {
			return &redirectNotAllowedError{host: host}
		}
		req.Header.Del("Referer")
		left := leftSite(req, via)
		host := normalHost(req.URL.Hostname())
		for name, vars := range secretHeaders {
			if left || slices.ContainsFunc(vars, func(v string) bool { return !a.secretAllowed(v, host) }) {
				req.Header.Del(name)
			}
		}
		return nil
	}
}

// leftSite reports whether any request in the chain so far, ending in req, went to a host other
// than the original request's host or a subdomain of it. That is when http.Client stops sending
// Authorization and Cookie, and as there, a later redirect back doesn't restore them. Hosts are
// compared as they are in the URLs, so any host http.Client counts as different is different here
// too.
func leftSite(req *http.Request, via []*http.Request) bool {
	original := via[0].URL.Hostname()
	if !isDomainOrSubdomain(req.URL.Hostname(), original) {
		return true
	}
	for _, r := range via[1:] {
		if !isDomainOrSubdomain(r.URL.Hostname(), original) {
			return true
		}
	}
	return false
}

// redirectNotAllowedError is checkRedirect's error for a redirect to a host that isn't an allowed
// domain. Send turns it into a non-retryable error.
type redirectNotAllowedError struct {
	host string
}

func (e *redirectNotAllowedError) Error() string {
	return fmt.Sprintf("redirected to %q, which is not on the Outbound Connector's list of allowed domains (%s), so the redirect wasn't followed",
		e.host, AllowedDomainsEnvVar)
}

// secretAllowed reports whether the secret variable name may be sent to host: its _DOMAINS list
// allows it. A variable without a list is sent nowhere.
func (a *HTTPActivities) secretAllowed(name, host string) bool {
	domains, ok := a.secretDomains[name]
	return ok && hostIn(host, domains)
}

// locationGuard is the transport for one request. http.Client parses a 3xx's Location before it
// calls CheckRedirect, and fails if it can't, without the response, as an error that would be
// retried: a write the server already received would be sent again, even with redirects off. So
// locationGuard hides a Location that can't be parsed, and http.Client returns that 3xx as the
// response, as it does a redirect not followed; restore puts the Location back for the caller.
type locationGuard struct {
	base     http.RoundTripper
	resp     *http.Response // the response whose Location was hidden
	location []string
}

func (g *locationGuard) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := g.base.RoundTrip(req)
	if err != nil || resp.StatusCode < 300 || resp.StatusCode > 399 {
		return resp, err
	}
	if loc := resp.Header.Get("Location"); loc != "" {
		if _, perr := req.URL.Parse(loc); perr != nil {
			g.resp, g.location = resp, resp.Header.Values("Location")
			resp.Header.Del("Location")
		}
	}
	return resp, nil
}

// restore puts back the Location hidden from resp, if any.
func (g *locationGuard) restore(resp *http.Response) {
	if resp != nil && resp == g.resp {
		resp.Header["Location"] = g.location
	}
}
