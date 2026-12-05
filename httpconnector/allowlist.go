package httpconnector

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/idna"
)

// AllowedDomainsEnvVar names the environment variable on the Outbound Connector that limits which
// hosts requests can go to: a comma-separated list of domains, such as
// "temporal.io, api.stripe.com". A domain allows itself and its subdomains. An entry with a leading
// Exclude, such as "!internal.temporal.io", excludes that host and its subdomains, whatever the
// order of the entries. It is required: unset
// or empty, the Outbound Connector doesn't start. Set to DisableAllowlist, any host is allowed. When redirects
// are followed (AllowRedirectsEnvVar), every redirect is checked too: one to a host that isn't
// allowed isn't followed.
const AllowedDomainsEnvVar = "HTTP_CONNECTOR_ALLOWED_DOMAINS"

// DisableAllowlist is the value of AllowedDomainsEnvVar that turns the allowlist off, so the
// Outbound Connector calls any host. It must be the whole value; case and surrounding spaces are ignored.
const DisableAllowlist = "DISABLE ALLOWLIST"

// Exclude starts an entry in a list of domains that excludes a host and its subdomains from the
// ones the list's other entries allow, such as "!internal.example.com" with "example.com".
const Exclude = "!"

// ParseDomains reads v, the value of the variable name, as a list of domains: DisableAllowlist,
// which gives nil, or comma-separated domains, lower case and without spaces. An entry starting
// with Exclude keeps it, before the domain. An entry that isn't a bare domain (see domainProblem),
// an empty entry, an exclusion that isn't a subdomain of a domain the list allows, or a list of
// only exclusions is an error, which quotes the entry only if showEntries is set.
func ParseDomains(name, v string, showEntries bool) ([]string, error) {
	v = strings.TrimSpace(v)
	if strings.EqualFold(v, DisableAllowlist) {
		return nil, nil
	}
	var domains, allowed []string
	entryName := func(i int, entry string) string {
		if showEntries {
			return fmt.Sprintf("%q", strings.TrimSpace(entry))
		}
		return fmt.Sprintf("entry %d", i+1)
	}
	entries := strings.Split(v, ",")
	for i, entry := range entries {
		d, excluded := strings.CutPrefix(strings.TrimSpace(entry), Exclude)
		d = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(d)), ".")
		if problem := domainProblem(d); problem != "" {
			if !showEntries && problem == problemCharacter {
				problem += " (is a secret in this variable by mistake?)"
			}
			return nil, fmt.Errorf("%s must be a comma-separated list of domains, such as \"example.com, api.example.org\"; %s isn't a domain: %s",
				name, entryName(i, entry), problem)
		}
		if excluded {
			d = Exclude + d
		} else {
			allowed = append(allowed, d)
		}
		domains = append(domains, d)
	}
	if len(allowed) == 0 {
		return nil, fmt.Errorf("%s has only exclusions (entries starting with %s): list the domains to allow too, such as \"example.com, !internal.example.com\"",
			name, Exclude)
	}
	for i, d := range domains {
		ex, ok := strings.CutPrefix(d, Exclude)
		if ok && !slices.ContainsFunc(allowed, func(a string) bool { return ex != a && isDomainOrSubdomain(ex, a) }) {
			return nil, fmt.Errorf("%s: %s excludes a host no other entry allows; an exclusion must be a subdomain of a listed domain, such as \"!internal.example.com\" with \"example.com\"",
				name, entryName(i, entries[i]))
		}
	}
	return domains, nil
}

// problemCharacter is domainProblem's reason for a character no domain has.
const problemCharacter = "it has a character other than letters, digits, hyphens and dots"

// domainProblem says why d, in lower case, isn't a domain name or IPv4 address, or is "" if it is
// one: at least two dot-separated labels of letters, digits and hyphens. A single label, such as a
// top-level domain like "com", isn't one: it would allow every host under it. A last label of only
// digits makes d an IPv4 address, as in a URL, so it must be a complete one: "10.0" or "0.5" isn't
// a domain. The reason never quotes d, which can be a secret put in the wrong variable.
func domainProblem(d string) string {
	switch {
	case d == "":
		return "it is empty"
	case strings.Contains(d, "://"):
		return "it has a scheme, such as https://; give the host alone"
	case strings.Contains(d, "*"):
		return "it has a wildcard; a domain already allows its subdomains"
	case strings.ContainsAny(d, "/?#"):
		return "it has a path; give the host alone"
	case strings.Contains(d, ":"):
		return "it has a port, or is an IPv6 address, which can't be listed"
	case strings.ContainsAny(d, " \t"):
		return "it has a space; separate entries with commas"
	case strings.Trim(d, "abcdefghijklmnopqrstuvwxyz0123456789.-") != "":
		return problemCharacter
	case !strings.Contains(d, "."):
		return "it is a single label, such as com or localhost, which would allow every host under it; give at least two, such as example.com"
	}
	if last := d[strings.LastIndexByte(d, '.')+1:]; last != "" && strings.Trim(last, "0123456789") == "" {
		if ip, err := netip.ParseAddr(d); err != nil || !ip.Is4() {
			return "it ends in a number, so it is read as an IPv4 address, but isn't a complete one, such as 10.0.0.5"
		}
		return ""
	}
	for label := range strings.SplitSeq(d, ".") {
		if label == "" {
			return "it has an empty label, such as a leading dot or two dots in a row"
		}
	}
	return ""
}

// CheckDomain reports an error if rawURL's host isn't allowed by AllowedDomainsEnvVar: it must be
// one of the domains or a subdomain of one, and not excluded. With the allowlist disabled, every host is allowed. The
// request operation calls it before starting the activity, and Request before sending.
func (a *HTTPActivities) CheckDomain(rawURL string) error {
	if a.domains == nil {
		return nil
	}
	u, err := parseURL(rawURL)
	if err != nil {
		return err
	}
	host := normalHost(u.Hostname())
	if a.allowedHost(host) {
		return nil
	}
	return fmt.Errorf("domain %q is not on the Outbound Connector's list of allowed domains (%s)", host, AllowedDomainsEnvVar)
}

// allowedHost reports whether host, from normalHost, is one of the allowed domains or a subdomain
// of one, and not excluded. With the allowlist disabled (nil domains), every host is allowed.
func (a *HTTPActivities) allowedHost(host string) bool {
	return hostIn(host, a.domains)
}

// hostIn reports whether host, from normalHost, is one of domains or a subdomain of one, and is
// neither an excluded domain (an entry starting with Exclude) nor a subdomain of one. nil, from
// DisableAllowlist, holds every host.
func hostIn(host string, domains []string) bool {
	if domains == nil {
		return true
	}
	in := false
	for _, d := range domains {
		if ex, ok := strings.CutPrefix(d, Exclude); ok {
			if isDomainOrSubdomain(host, ex) {
				return false
			}
		} else if isDomainOrSubdomain(host, d) {
			in = true
		}
	}
	return in
}

// isDomainOrSubdomain reports whether host is domain or a subdomain of it, at a dot boundary. Both
// must be in the same form, such as lower case. An IP address, as host or as domain, only matches
// exactly: "x.10.0.0.5" isn't under "10.0.0.5", and "10.0.0.5" isn't under "0.0.5". A host with a
// colon or percent sign is an IPv6 address, possibly with a zone, which also only matches exactly.
func isDomainOrSubdomain(host, domain string) bool {
	if host == domain {
		return true
	}
	if strings.ContainsAny(host, ":%") || isIP(host) || isIP(domain) {
		return false
	}
	return strings.HasSuffix(host, "."+domain)
}

// isIP reports whether s is an IP address.
func isIP(s string) bool {
	_, err := netip.ParseAddr(s)
	return err == nil
}

// normalHost is a URL's host name as the allowed domains are matched against it: in the ASCII form
// Go's transport dials (an internationalized name such as bücher.example.com becomes
// xn--bcher-kva.example.com, as list entries are written), lower case, without a port or trailing
// dot. parseURL refuses a host with no ASCII form, so the conversion doesn't fail here.
func normalHost(hostname string) string {
	if ascii, err := asciiHost(hostname); err == nil {
		hostname = ascii
	}
	return strings.TrimSuffix(strings.ToLower(hostname), ".")
}

// asciiHost is hostname in ASCII, converted as Go's transport converts it before dialing.
func asciiHost(hostname string) (string, error) {
	for i := range len(hostname) {
		if hostname[i] >= utf8.RuneSelf {
			return idna.Lookup.ToASCII(hostname)
		}
	}
	return hostname, nil
}
