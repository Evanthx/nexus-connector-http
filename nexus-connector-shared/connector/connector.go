// Package connector is the contract between a connector and the program that hosts it. A
// connector (HTTP, Kafka, ...) holds everything about its system: its settings, its client, and
// the Nexus service and activities it serves. A host, such as nexushost, holds everything about
// running: the task queue, the Temporal connection, startup and shutdown. The host knows a
// connector only through these interfaces, so one host runs every connector unchanged.
package connector

import (
	"context"

	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
	"go.temporal.io/sdk/worker"
)

// Connector is a connector before it is configured: what it reads and how to build it.
type Connector interface {
	// Command is how to run the connector's Outbound Connector, for the setup page and docs, such
	// as "go run ./cmd/outbound".
	Command() string
	// Settings is every environment variable the connector itself reads. The host adds its own
	// (the task queue, Temporal), so these never include them.
	Settings() Settings
	// New builds the connector from vals, which the host loaded from env with Settings and the
	// host's own variables, all checked. env is where it reads anything at request time, such as
	// a secret. An error stops the program before it serves, listed with every other problem.
	New(vals *settings.Values, env settings.Env) (Instance, error)
}

// Settings is a connector's own variables, for the host to load, check, document and show on the
// setup page.
type Settings struct {
	// Sections are the connector's variables in the order the setup page and docs show them. The
	// host shows its own task queue section first and the Temporal section last.
	Sections []*settings.Section
	// Rules check the connector's variables against each other (see settings.Program.Rules).
	Rules []func(env settings.Env) error
	// TemporalDocs is Markdown added to TEMPORAL_ADDRESS's help in the docs, such as a link to the
	// repo's section on connecting to Temporal Cloud.
	TemporalDocs string
}

// Instance is a configured connector, ready to serve.
type Instance interface {
	// Register registers the connector's Nexus services and any activities they start on r.
	Register(r worker.Registry)
	// Wait returns once the connector's system can be used, such as a connection to Kafka that
	// works, retrying and logging until then; it must change nothing. It returns an error only for
	// a problem waiting can't fix. A connector with nothing to wait for returns nil at once.
	Wait(ctx context.Context) error
	// Report is the connector's settings, for the startup report, and what it will do with them,
	// one statement each. env is where the settings were read from, so defaults can be marked. It
	// names secret variables, never their values.
	Report(env settings.Env) (sections []report.Section, behavior []string)
	// Close releases what New opened. The host calls it once, after the worker stops.
	Close() error
}
