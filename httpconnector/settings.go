package httpconnector

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/connector"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
)

// Connector is the HTTP connector, for a host such as nexushost to run:
//
//	nexushost.Main(httpconnector.Connector{})
//
// Its settings are the variables below. The host adds its own: the task queue and the Temporal
// connection.
type Connector struct{}

var _ connector.Connector = Connector{}

// Command is how to run the Outbound Connector.
func (Connector) Command() string { return "go run ./cmd/outbound" }

// Settings is every environment variable the HTTP connector reads, in the order the setup page and
// docs/setup.md show them.
func (Connector) Settings() connector.Settings {
	return connector.Settings{
		Sections: []*settings.Section{
			{Title: "Allowed hosts", Variables: []*settings.Variable{allowedDomainsSetting.Variable}},
			{Title: "Secrets", Families: []*settings.Family{secretsFamily.Family}},
			{Title: "Requests", Variables: []*settings.Variable{
				allowRedirectsSetting.Variable, attemptTimeoutSetting.Variable, rateLimitSetting.Variable,
				maxDurationSetting.Variable,
			}},
			networkSection,
		},
		TemporalDocs: "See [Connecting to Temporal Cloud or another server](#connecting-to-temporal-cloud-or-another-server).",
	}
}

// New is the connector configured from vals, which the host loaded with Settings: an
// HTTPActivities with an empty rate-limit cache, reading secrets from env when a request names one.
func (Connector) New(vals *settings.Values, env settings.Env) (connector.Instance, error) {
	return New(ConfigFrom(vals), env), nil
}

// ConfigFrom is the HTTP connector's configuration in vals, which a host loaded with Connector's
// settings (such as nexushost.Program(Connector{}).Load). Code that runs the connector its own way,
// such as nexus-connector-openapi, passes it to New.
func ConfigFrom(vals *settings.Values) Config {
	return Config{
		AllowedDomains:  allowedDomainsSetting.From(vals),
		AllowRedirects:  allowRedirectsSetting.From(vals),
		AttemptTimeout:  attemptTimeoutSetting.From(vals),
		RateLimitWindow: rateLimitSetting.From(vals),
		MaxDuration:     maxDurationSetting.From(vals),
		SecretDomains:   secretsFamily.From(vals),
	}
}

var allowedDomainsSetting = settings.Define(settings.Variable{
	Name:     AllowedDomainsEnvVar,
	Required: "yes",
	Default:  "none",
	Help: "The hosts the Outbound Connector may call: a comma-separated list of domains, such as `temporal.io, api.stripe.com`; " +
		"spaces are ignored. Each domain allows itself and its subdomains; an IPv4 address allows only itself. " +
		"An entry starting with `!`, such as `!internal.temporal.io`, excludes that host and its subdomains; it must be a " +
		"subdomain of a listed domain. " +
		"A redirect to a host not on the list isn't followed. `" + DisableAllowlist + "` as the whole value allows " +
		"any host, including ones on the Outbound Connector's own network. Unset or empty, or an entry with a scheme, port, " +
		"path or `*`, a single label such as `com` or `localhost`, or a partial IPv4 address such as `10.0`, " +
		"stops the Outbound Connector at startup.",
	Docs: "See [Usage — allowed domains](usage.md#allowed-domains).",
}, parseAllowedDomains)

var secretsFamily = settings.DefineFamily(settings.Family{
	Prefix: SecretEnvPrefix,
	Members: []settings.Member{
		{
			Label:  "Secret",
			Secret: true,
			Help: "The secret, such as an API key: only the key, such as `sk_live_...`, never a scheme such as `Bearer `. " +
				"Requests name the variable, never the value, in a header or query parameter value, and the Outbound " +
				"Connector puts the key in its place, so the value stays out of workflow history; an `Authorization` " +
				"header that is only the name is sent as `Bearer <key>`. It is redacted from responses and errors. " +
				"A value starting with `Bearer ` or `Basic `, or of the form `<scheme> <key>` such as `token ghp_...`, " +
				"stops the Outbound Connector at startup, as does a name with anything but A-Z, 0-9 and _ after the prefix.",
		},
		{
			Suffix:      SecretDomainsSuffix,
			Label:       "Allowed domains",
			Required:    "for each secret",
			Placeholder: "api.example.com",
			Help: "Where the secret may be sent: a list like `" + AllowedDomainsEnvVar + "`, such as `api.stripe.com`, " +
				"or `" + DisableAllowlist + "` for any host the Outbound Connector may call. A request that would send the " +
				"secret anywhere else fails without being sent. A secret without its list, or a list without its " +
				"secret, stops the Outbound Connector at startup. Never a secret itself.",
		},
	},
	Help: "Secrets, such as API keys, that requests name rather than carry, each with the hosts it may be sent to. " +
		"Name a secret after the API it is for, such as `" + SecretEnvPrefix + "STRIPE`.",
	AddButton: "Add secret and allowed domains",
	AddHelp: "Name the secret after the API it is for, such as STRIPE, in upper-case letters, digits and underscores. " +
		"This adds " + SecretEnvPrefix + "<NAME>, which holds the secret, and " + SecretEnvPrefix + "<NAME>" +
		SecretDomainsSuffix + ", the hosts it may be sent to. Requests then name " + SecretEnvPrefix +
		"<NAME> in a header or query parameter value.",
	Example: "STRIPE",
	Docs:    "See [Usage — API keys and secrets](usage.md#api-keys-and-secrets).",
}, func(env settings.Env) (map[string][]string, error) {
	return ReadSecretDomains(env.Environ())
})

var allowRedirectsSetting = settings.Define(settings.Variable{
	Name:    AllowRedirectsEnvVar,
	Default: "false",
	Help: "`true` to follow redirects, up to 10, except from https to http and to a host not in `" +
		AllowedDomainsEnvVar + "`; headers filled from a secret are dropped once a redirect leaves the original " +
		"host. `false` follows none, even on the same host: the 3xx fails, not retried, with its response. " +
		"Takes any value Go's `strconv.ParseBool` does.",
	Docs: "See [Usage — redirects](usage.md#redirects).",
}, func(v string) (bool, error) {
	return settings.Bool(AllowRedirectsEnvVar)(strings.TrimSpace(v))
})

var attemptTimeoutSetting = settings.Define(settings.Variable{
	Name:    AttemptTimeoutEnvVar,
	Default: "60",
	Help: "How long one attempt may take, in whole seconds, at least 10. Each HTTP request times out 5 seconds " +
		"sooner, so it fails with the Outbound Connector's own retryable error before the attempt times out. A caller's " +
		"Nexus operation needs at least this plus 10 seconds.",
}, parseAttemptTimeout)

var rateLimitSetting = settings.Define(settings.Variable{
	Name:    RateLimitMinutesEnvVar,
	Default: "5",
	Help: "How long a rate-limit key (the URL plus who is calling) is held back after a 429 response, in whole " +
		"minutes, at least 1. Until then, requests with that key fail without being sent, and retry when it ends. A " +
		"`Retry-After` header on the 429 that asks for less time is used instead.",
}, settings.Minutes(RateLimitMinutesEnvVar, defaultRateLimitWindow))

// defaultRateLimitWindow is the window when RateLimitMinutesEnvVar is unset or empty. A live entry
// blocks every caller with that key for the window, so the endpoint is probed about once per
// window: the waiting requests all retry when it ends, and if the first one's 429 comes back before
// the others check, they wait another window. Requests that check at the same moment all go out.
const defaultRateLimitWindow = 5 * time.Minute

var maxDurationSetting = settings.Define(settings.Variable{
	Name:    MaxDurationEnvVar,
	Default: "1500 (25 hours)",
	Help: "The longest a call keeps retrying, in whole minutes, at least 1, when the caller's Nexus operation " +
		"has a longer timeout or none.",
}, settings.Minutes(MaxDurationEnvVar, 25*time.Hour))

// networkSection is the proxy settings Go's net/http reads (http.ProxyFromEnvironment, which the
// Outbound Connector's requests use through http.DefaultTransport) and gRPC reads for the connection to
// Temporal (its delegating resolver calls http.ProxyFromEnvironment for an https URL of the
// address, so it uses HTTPS_PROXY and NO_PROXY only).
var networkSection = &settings.Section{Title: "Network", Variables: []*settings.Variable{
	{
		Name: "HTTPS_PROXY", Default: "none", External: "Go's HTTP client and gRPC", Aliases: []string{"https_proxy"},
		Mask: settings.MaskURLPassword,
		Help: "The proxy for the Outbound Connector's requests to `https` URLs and for its connection to Temporal, such as " +
			"`http://proxy.example:8080`, or `http://user:password@proxy.example:8080` for a proxy that asks for a " +
			"password. `" + AllowedDomainsEnvVar + "` still checks the host requested, not the proxy. Requests to " +
			"`localhost` and loopback addresses never use a proxy.",
	},
	{
		Name: "HTTP_PROXY", Default: "none", External: "Go's HTTP client", Aliases: []string{"http_proxy"},
		Mask: settings.MaskURLPassword,
		Help: "The proxy for the Outbound Connector's requests to `http` URLs, in the same form as `HTTPS_PROXY`. The " +
			"connection to Temporal doesn't use it.",
	},
	{
		Name: "NO_PROXY", Default: "none", External: "Go's HTTP client and gRPC", Aliases: []string{"no_proxy"},
		Help: "Hosts reached without the proxies, for requests and the connection to Temporal: a comma-separated " +
			"list of domains (each with its subdomains; with a leading `.`, subdomains only), IP addresses or CIDR " +
			"ranges, each optionally with a port, or `*` for every host.",
	},
}}

// parseAllowedDomains reads AllowedDomainsEnvVar's value, v: the domains, lower case and without
// spaces, or nil for DisableAllowlist, which allows any host. Unset, empty or only spaces is an
// error, and so is an entry that isn't a bare domain (see ParseDomains).
func parseAllowedDomains(v string) ([]string, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return nil, settings.Required(AllowedDomainsEnvVar, fmt.Sprintf(
			"a comma-separated list of the domains the Outbound Connector may call, such as \"example.com, api.example.org\", or %q to allow any host",
			DisableAllowlist))
	}
	return ParseDomains(AllowedDomainsEnvVar, v, true)
}

// parseAttemptTimeout reads AttemptTimeoutEnvVar's value, v, as whole seconds, at least
// MinAttemptTimeout, or DefaultAttemptTimeout if it is unset or empty.
func parseAttemptTimeout(v string) (time.Duration, error) {
	if v == "" {
		return DefaultAttemptTimeout, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || time.Duration(n)*time.Second < MinAttemptTimeout {
		return 0, fmt.Errorf("%s must be a whole number of seconds, at least %d; got %q",
			AttemptTimeoutEnvVar, int(MinAttemptTimeout/time.Second), v)
	}
	return time.Duration(n) * time.Second, nil
}
