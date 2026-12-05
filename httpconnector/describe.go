package httpconnector

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
)

// Report is the HTTP connector's settings, defaults marked, for the startup report, and what it
// will do with them: what it serves, how each call runs, and Describe's lines. env is where the
// settings were read from. The host adds the task queue and the Temporal connection. It names
// secret variables, never their values.
func (a *HTTPActivities) Report(env settings.Env) ([]report.Section, []string) {
	domains := DisableAllowlist
	if a.domains != nil {
		domains = strings.Join(a.domains, ", ")
	}
	sections := []report.Section{
		{Title: "Allowed hosts", Settings: []report.Setting{{Name: AllowedDomainsEnvVar, Value: domains}}},
		{Title: "Requests", Settings: []report.Setting{
			report.Env(env, AllowRedirectsEnvVar, a.allowRedirects),
			report.Env(env, AttemptTimeoutEnvVar, a.attemptTimeout),
			report.Env(env, RateLimitMinutesEnvVar, a.lim.ttl),
			report.Env(env, MaxDurationEnvVar, a.maxTotal),
		}},
	}
	behavior := append([]string{"Serve the HTTPService Nexus service, with the operation request.", activityLine}, a.Describe()...)
	return sections, behavior
}

// Describe is the Outbound Connector's setup as lines to log at startup: the allowed domains, or that the
// allowlist is disabled, then each secret variable and the hosts it may be sent to. It names
// variables and domains, never a secret's value.
func (a *HTTPActivities) Describe() []string {
	lines := []string{allowlistLine(a.domains)}
	if len(a.secretDomains) == 0 {
		return append(lines, "Secrets: none")
	}
	for _, name := range slices.Sorted(maps.Keys(a.secretDomains)) {
		lines = append(lines, fmt.Sprintf("Secret %s may be sent to: %s", name, secretHostsLine(a.secretDomains[name], a.domains)))
	}
	return lines
}

func allowlistLine(domains []string) string {
	if domains == nil {
		return fmt.Sprintf("Calls to any domain are allowed: the allowlist is disabled (%s is %q)", AllowedDomainsEnvVar, DisableAllowlist)
	}
	return fmt.Sprintf("Only calls to these domains are allowed (%s): %s", AllowedDomainsEnvVar, strings.Join(domains, ", "))
}

func secretHostsLine(secretDomains, allowed []string) string {
	switch {
	case secretDomains != nil:
		return strings.Join(secretDomains, ", ")
	case allowed == nil:
		return fmt.Sprintf("any host (%s)", DisableAllowlist)
	default:
		return fmt.Sprintf("any allowed domain (%s)", DisableAllowlist)
	}
}

// activityLine says how each call runs, for the startup report.
var activityLine = fmt.Sprintf("Run each call as a standalone activity, retried with this connector's policy until 10 seconds "+
	"before the caller's Nexus operation times out, or %s.", MaxDurationEnvVar)
