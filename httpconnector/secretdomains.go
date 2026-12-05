package httpconnector

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/temporalio/nexus-connector-http/generated/httpapi"
)

// SecretDomainsSuffix ends the name of the variable that lists the hosts a secret may be sent to:
// HTTP_CONNECTOR_SECRET_STRIPE_KEY may be sent only to the hosts in
// HTTP_CONNECTOR_SECRET_STRIPE_KEY_DOMAINS, a list like AllowedDomainsEnvVar's, such as
// "api.stripe.com" or "google.com, googleapis.com", or DisableAllowlist for any allowed host.
// Every secret variable must have one, or the Outbound Connector doesn't start. A variable with this suffix is
// a list, never a secret.
const SecretDomainsSuffix = "_DOMAINS"

// ReadSecretDomains reads, for each secret variable in environ (name=value pairs, as
// settings.Env.Environ returns them), the domains in its SecretDomainsSuffix variable: the
// secrets' check in the setup package, which gives the result to New as Config.SecretDomains. A
// secret variable is one that
// starts with SecretEnvPrefix, doesn't end with SecretDomainsSuffix, and isn't empty. A nil list,
// from DisableAllowlist, allows any host the allowlist allows. It reports every secret without a
// valid list, every list whose secret is unset or empty, and every secret that starts with a scheme
// (see checkNoScheme), in one error. The error names variables, never values, in case a secret was
// put in a list's variable by mistake.
func ReadSecretDomains(environ []string) (map[string][]string, error) {
	secretVars := make(map[string]bool)
	lists := make(map[string]string) // secret variable → its list's value
	badNames := make(map[string]bool)
	var schemeErrs []error
	for _, kv := range environ {
		name, v, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(name, SecretEnvPrefix) {
			continue
		}
		if base := strings.TrimSuffix(name, SecretDomainsSuffix); !isSecretName(base) {
			badNames[base] = true
			continue
		}
		if secretVar, ok := strings.CutSuffix(name, SecretDomainsSuffix); ok {
			lists[secretVar] = v
		} else if v != "" {
			secretVars[name] = true
			if err := checkNoScheme(name, v); err != nil {
				schemeErrs = append(schemeErrs, err)
			}
		}
	}
	domains := make(map[string][]string, len(secretVars))
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(badNames)) {
		errs = append(errs, fmt.Errorf("%s: after %s, a secret's name may use only A-Z, 0-9 and _, so a request can name it; rename it",
			name, SecretEnvPrefix))
	}
	slices.SortFunc(schemeErrs, func(a, b error) int { return strings.Compare(a.Error(), b.Error()) })
	errs = append(errs, schemeErrs...)
	for _, name := range slices.Sorted(maps.Keys(secretVars)) {
		listVar := name + SecretDomainsSuffix
		v, ok := lists[name]
		if base, typo := strings.CutSuffix(name, "_DOMAIN"); typo && !ok && secretVars[base] {
			errs = append(errs, fmt.Errorf("%s looks like a misspelling of %s: a list's name ends in %s",
				name, base+SecretDomainsSuffix, SecretDomainsSuffix))
			continue
		}
		if !ok || strings.TrimSpace(v) == "" {
			errs = append(errs, fmt.Errorf("%s needs %s: set it to the domains the secret may be sent to, such as \"api.example.com\", or to %q to allow any host the Outbound Connector may call",
				name, listVar, DisableAllowlist))
			continue
		}
		d, err := ParseDomains(listVar, v, false)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		domains[name] = d
	}
	for _, name := range slices.Sorted(maps.Keys(lists)) {
		if !secretVars[name] {
			errs = append(errs, fmt.Errorf("%s is set, but %s, the secret it is for, is unset or empty", name+SecretDomainsSuffix, name))
		}
	}
	return domains, errors.Join(errs...)
}

// checkNoScheme reports an error if the secret variable name's value, v, starts with a scheme: the
// variable holds only the key, and the Outbound Connector adds the scheme (see fillHeader). This
// also catches a variable set up the old way, holding the whole Authorization header. Bearer and
// Basic, in any letter case, are named; any other value of the form "<scheme> <key>", one word and
// a space then text with no space, such as "token ghp_x", is refused too, or it would be sent as
// "Bearer token ghp_x". The error names the variable, never its value.
func checkNoScheme(name, v string) error {
	for _, scheme := range []string{"Bearer ", "Basic "} {
		if len(v) >= len(scheme) && strings.EqualFold(v[:len(scheme)], scheme) {
			return fmt.Errorf("%s starts with %q: it should hold only the key; the Outbound Connector adds the scheme", name, scheme)
		}
	}
	if schemeAndKey.MatchString(v) {
		return fmt.Errorf("%s looks like \"<scheme> <key>\": it should hold only the key; the Outbound Connector adds the scheme (Bearer for a bare name in Authorization)", name)
	}
	return nil
}

// schemeAndKey matches a value of the form "<scheme> <key>": an HTTP auth scheme name (RFC 9110
// token characters), one space, then a key with no space.
var schemeAndKey = regexp.MustCompile(`^[A-Za-z0-9!#$%&'*+.^_|~-]+ [^ ]+$`)

// CheckSecretDomains reports an error if req names a secret variable, in a header or query
// parameter value, that may not be sent to req's host: the host must be one of the domains in
// the variable's SecretDomainsSuffix list or a subdomain of one, matched as for
// AllowedDomainsEnvVar. The request operation calls it before starting the activity, and
// Request before sending. The error names variables and the host, never a value.
//
// Redirects need no check of their own. A redirect is sent a secret only while it stays on the
// original host or its subdomains, all of which are in the list since the original host is: the
// Outbound Connector drops secret headers once a redirect leaves (see checkRedirect), and a key in the
// query isn't carried over.
func (a *HTTPActivities) CheckSecretDomains(req httpapi.RequestInput) error {
	vars := requestSecretVars(req)
	if len(vars) == 0 {
		return nil
	}
	u, err := parseURL(req.URL)
	if err != nil {
		return err
	}
	host := normalHost(u.Hostname())
	var errs []error
	for _, name := range vars {
		domains, ok := a.secretDomains[name]
		switch {
		case !ok:
			errs = append(errs, fmt.Errorf("%s has no %s on the Outbound Connector, so it isn't sent", name, name+SecretDomainsSuffix))
		case !hostIn(host, domains):
			errs = append(errs, fmt.Errorf("%s may not be sent to %q: it isn't in %s", name, host, name+SecretDomainsSuffix))
		default: // the host is on the secret's list
		}
	}
	return errors.Join(errs...)
}

// CheckSecretsAllowed reports each domain in a secret's SecretDomainsSuffix list, other than its
// exclusions, that the allowed domains (AllowedDomainsEnvVar) don't hold: the Outbound Connector never calls it, so the secret is never
// sent there, which usually means one of the two lists is wrong. With the allowlist disabled, or a
// secret's list DisableAllowlist, there is nothing to report. The Outbound Connector starts either way; the
// setup page's Test reports it. The error names variables and domains, never a value.
func (a *HTTPActivities) CheckSecretsAllowed() error {
	if a.domains == nil {
		return nil
	}
	var errs []error
	for _, name := range slices.Sorted(maps.Keys(a.secretDomains)) {
		for _, d := range a.secretDomains[name] {
			if !strings.HasPrefix(d, Exclude) && !hostIn(d, a.domains) {
				errs = append(errs, fmt.Errorf("%s lists %q, which isn't within %s, so the Outbound Connector won't call it",
					name+SecretDomainsSuffix, d, AllowedDomainsEnvVar))
			}
		}
	}
	return errors.Join(errs...)
}

// requestSecretVars are the secret variables req names, sorted, once each: every name in a header or
// query parameter value (see secretName). The URL and the body are never searched.
func requestSecretVars(req httpapi.RequestInput) []string {
	set := make(map[string]bool)
	if req.Headers != nil {
		for _, v := range req.Headers.AdditionalProperties {
			for _, name := range secretNames(v) {
				set[name] = true
			}
		}
	}
	if req.QueryParams != nil {
		for _, v := range req.QueryParams.AdditionalProperties {
			for _, name := range secretNames(v) {
				set[name] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(set))
}
