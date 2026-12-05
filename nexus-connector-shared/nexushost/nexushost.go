// Package nexushost runs any connector (see package connector) as a Nexus service, in a program of
// its own, the Outbound Connector. It owns everything about running: the task queue
// (NEXUS_TASK_QUEUE), the Temporal connection (TEMPORAL_* and the profile file, with the payload
// codec), the startup checks and report, the worker, and shutdown. The connector supplies its
// settings, its startup wait, and the Nexus service and activities to register.
//
// A connector's main is:
//
//	func main() {
//		if err := nexushost.Main(httpconnector.Connector{}); err != nil {
//			log.Fatal(err)
//		}
//	}
package nexushost

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/connector"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/startup"
	"github.com/temporalio/nexus-connector-http/nexus-connector-shared/temporalclient"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// TaskQueueEnvVar names the task queue the Outbound Connector polls and its Nexus endpoint
// targets. It is required: there is no default, so two deployments never share one by accident.
const TaskQueueEnvVar = "NEXUS_TASK_QUEUE"

// ProgramName is what the host calls the program it runs, in logs, errors and the setup page.
const ProgramName = "Outbound Connector"

// TaskQueue is the task queue variable. It has no default.
var TaskQueue = settings.Define(settings.Variable{
	Name:     TaskQueueEnvVar,
	Required: "yes",
	Help: "The task queue the " + ProgramName + " polls and its Nexus endpoint targets. " +
		"There is no default. Give each " + ProgramName + " in a namespace its own.",
}, settings.RequiredText(TaskQueueEnvVar, "the task queue the "+ProgramName+"'s Nexus endpoint targets"))

// Program is every variable the Outbound Connector reads when it runs conn: the host's task queue
// first, then the connector's own sections, then the Temporal connection. The setup page and the
// generated docs use it, so they list exactly what the program reads.
func Program(conn connector.Connector) *settings.Program {
	s := conn.Settings()
	sections := []*settings.Section{{Title: "Nexus service", Variables: []*settings.Variable{TaskQueue.Variable}}}
	sections = append(sections, s.Sections...)
	sections = append(sections, settings.Temporal{
		NamespaceHelp: "The namespace the " + ProgramName + " runs in. The Nexus endpoint must target it and `" + TaskQueueEnvVar +
			"`. There is no default: the " + ProgramName + " won't start unless this or the profile file sets it.",
		Docs: s.TemporalDocs,
	}.Section())
	return &settings.Program{
		ID:       "outbound",
		Name:     ProgramName,
		Command:  conn.Command(),
		Sections: sections,
		Rules:    s.Rules,
	}
}

// Main runs conn as the Outbound Connector until the process is interrupted or terminated, reading
// its settings from the process's environment. It returns Run's error: the caller, a program's
// main, exits with it.
func Main(conn connector.Connector) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return Run(ctx, conn, settings.OS())
}

// Run runs conn as the Outbound Connector, with its settings read from env, until ctx ends. It
// returns an error listing every problem if conn can't start, or the worker's error if it fails;
// nil once it stops after ctx ends, including while it is still starting.
func Run(ctx context.Context, conn connector.Connector, env settings.Env) error {
	return run(ctx, conn, env, startup.New(ProgramName, env))
}

// run is Run with the Startup to use, which tests give a fake Dial.
func run(ctx context.Context, conn connector.Connector, env settings.Env, s *startup.Startup) error {
	vals, err := Program(conn).Load(env)
	s.Config(err)
	var inst connector.Instance
	if err == nil {
		inst, err = conn.New(vals, env)
		s.Config(err)
	}
	opts, c := s.Temporal()
	if err := s.Problems(); err != nil {
		if inst != nil {
			_ = inst.Close()
		}
		return err
	}
	defer c.Close()
	defer func() {
		if err := inst.Close(); err != nil {
			log.Printf("Closing the connector: %v", err)
		}
	}()

	taskQueue := TaskQueue.From(vals)
	log.Print(Report(env, taskQueue, opts, inst))
	if err := s.Ready(ctx, inst.Wait); err != nil {
		if errors.Is(err, startup.ErrStopped) {
			log.Print("Stopped while starting")
			return nil
		}
		return err
	}

	w := worker.New(c, taskQueue, worker.Options{})
	inst.Register(w)
	log.Printf("Starting worker on namespace %q, task queue %q", opts.Namespace, taskQueue)
	// Ended when run returns too, so interruptCh's goroutine stops even if the worker fails first.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := w.Run(interruptCh(ctx)); err != nil {
		return fmt.Errorf("worker stopped: %w", err)
	}
	return nil
}

// Report is the startup report: the task queue, the connector's settings, the Temporal connection
// (opts, the client options it connects with), then what the program will do.
func Report(env settings.Env, taskQueue string, opts client.Options, inst connector.Instance) string {
	sections, behavior := inst.Report(env)
	all := append([]report.Section{{Title: "Nexus service", Settings: []report.Setting{{Name: TaskQueueEnvVar, Value: taskQueue}}}}, sections...)
	all = append(all, temporalclient.Section(env, opts))
	behavior = append([]string{fmt.Sprintf("Take Nexus requests on the task queue %q: point the %s's Nexus endpoint at it.",
		taskQueue, ProgramName)}, behavior...)
	return report.Format(ProgramName, all, behavior)
}

// interruptCh is closed when ctx ends, for worker.Run.
func interruptCh(ctx context.Context) <-chan any {
	ch := make(chan any)
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch
}
