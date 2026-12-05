package nexushost

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/connector"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/startup"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

var colorSetting = settings.Define(settings.Variable{Name: "TEST_COLOR", Required: "yes", Help: "A color."},
	settings.RequiredText("TEST_COLOR", "a color"))

// fakeConnector records what the host did with it.
type fakeConnector struct {
	newErr error
	closed int
	got    string
}

func (f *fakeConnector) Command() string { return "go run ./cmd/test" }
func (f *fakeConnector) Settings() connector.Settings {
	return connector.Settings{
		Sections:     []*settings.Section{{Title: "Test", Variables: []*settings.Variable{colorSetting.Variable}}},
		TemporalDocs: "See the docs.",
	}
}
func (f *fakeConnector) New(vals *settings.Values, _ settings.Env) (connector.Instance, error) {
	if f.newErr != nil {
		return nil, f.newErr
	}
	f.got = colorSetting.From(vals)
	return &fakeInstance{f: f}, nil
}

type fakeInstance struct{ f *fakeConnector }

func (i *fakeInstance) Register(worker.Registry)   {}
func (i *fakeInstance) Wait(context.Context) error { return nil }
func (i *fakeInstance) Close() error               { i.f.closed++; return nil }
func (i *fakeInstance) Report(settings.Env) ([]report.Section, []string) {
	return []report.Section{{Title: "Test", Settings: []report.Setting{{Name: "TEST_COLOR", Value: i.f.got}}}}, []string{"Paint things " + i.f.got + "."}
}

// The program is the host's task queue, then the connector's sections, then Temporal.
func TestProgram_HostSectionsAroundTheConnectors(t *testing.T) {
	p := Program(&fakeConnector{})
	require.Equal(t, "outbound", p.ID)
	require.Equal(t, ProgramName, p.Name)
	require.Equal(t, "go run ./cmd/test", p.Command)
	var titles []string
	for _, s := range p.Sections {
		titles = append(titles, s.Title)
	}
	require.Equal(t, []string{"Nexus service", "Test", "Temporal"}, titles)
	require.Equal(t, TaskQueueEnvVar, p.Sections[0].Variables[0].Name)
	require.Equal(t, "See the docs.", p.Sections[2].Variables[0].Docs)
}

// Every problem is reported at once, before connecting is attempted to matter, and nothing is left open.
func TestRun_ReportsEveryProblem(t *testing.T) {
	f := &fakeConnector{}
	s := startup.New(ProgramName, settings.Map{})
	s.Dial = func(client.Options) (client.Client, error) { return nil, errors.New("no server") }
	err := run(context.Background(), f, settings.Map{}, s)
	require.ErrorContains(t, err, "The Outbound Connector can't start:")
	require.ErrorContains(t, err, TaskQueueEnvVar)
	require.ErrorContains(t, err, "TEST_COLOR")
}

// A connector that can't be built is a problem like any other, and an instance built before
// another problem stops the program is closed.
func TestRun_ClosesTheInstanceWhenItCantStart(t *testing.T) {
	env := settings.Map{TaskQueueEnvVar: "q", "TEST_COLOR": "blue", "TEMPORAL_NAMESPACE": "ns"}

	f := &fakeConnector{newErr: errors.New("the paint is dry")}
	s := startup.New(ProgramName, env)
	s.Dial = func(client.Options) (client.Client, error) { return nil, errors.New("no server") }
	err := run(context.Background(), f, env, s)
	require.ErrorContains(t, err, "the paint is dry")

	f = &fakeConnector{}
	s = startup.New(ProgramName, env)
	s.Dial = func(client.Options) (client.Client, error) { return nil, errors.New("no server") }
	err = run(context.Background(), f, env, s)
	require.ErrorContains(t, err, "no server")
	require.Equal(t, "blue", f.got)
	require.Equal(t, 1, f.closed)
}

func TestReport_TaskQueueConnectorThenTemporal(t *testing.T) {
	f := &fakeConnector{got: "blue"}
	r := Report(settings.Map{}, "q", client.Options{Namespace: "ns"}, &fakeInstance{f: f})
	require.Contains(t, r, TaskQueueEnvVar)
	require.Contains(t, r, "TEST_COLOR")
	require.Contains(t, r, `Take Nexus requests on the task queue "q"`)
	require.Contains(t, r, "Paint things blue.")
	require.Less(t, strings.Index(r, TaskQueueEnvVar), strings.Index(r, "TEST_COLOR"))
}
