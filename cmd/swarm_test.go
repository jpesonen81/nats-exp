package cmd

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

// End-to-end: the full swarm command path (plan load, connect,
// provision, pools, timed shutdown, summary) against an embedded
// server. Chaos probabilities are set in the plan but, without
// --allow-chaos, reapers must stay off and streams intact.
func TestRunSwarmCmdEndToEnd(t *testing.T) {
	js, url := startTestServerURL(t)

	origServer, origPlan, origSeed, origDur, origChaos :=
		serverURL, swarmPlanFile, swarmSeed, swarmDurationOverride, swarmAllowChaos
	defer func() {
		serverURL, swarmPlanFile, swarmSeed, swarmDurationOverride, swarmAllowChaos =
			origServer, origPlan, origSeed, origDur, origChaos
	}()

	serverURL = url
	swarmPlanFile = writeSwarmPlan(t, validSwarmPlan)
	swarmSeed = 42
	swarmDurationOverride = 2 * time.Second
	swarmAllowChaos = false

	cmd := &cobra.Command{}
	out := &bytes.Buffer{}
	errOut := &bytes.Buffer{}
	cmd.SetOut(out)
	cmd.SetErr(errOut)
	cmd.SetContext(context.Background())

	start := time.Now()
	if err := runSwarmCmd(cmd, nil); err != nil {
		t.Fatalf("runSwarmCmd: %v (stderr: %s)", err, errOut.String())
	}
	elapsed := time.Since(start)
	if elapsed < 1900*time.Millisecond || elapsed > 15*time.Second {
		t.Errorf("elapsed %v, want roughly the 2s overridden duration", elapsed)
	}

	output := out.String()
	for _, want := range []string{
		"chaos false",
		"Simulation complete:",
		"activePubs=0 activeSubs=0",
	} {
		if !strings.Contains(output, want) {
			t.Errorf("output missing %q:\n%s", want, output)
		}
	}

	if !regexp.MustCompile(`jsPubOK=[1-9][0-9]*`).MatchString(output) {
		t.Errorf("expected successful JetStream publishes in summary:\n%s", output)
	}
	if !regexp.MustCompile(`subAck=[1-9][0-9]*`).MatchString(output) {
		t.Errorf("expected successful subscriber acknowledgments in summary:\n%s", output)
	}
	if !strings.Contains(errOut.String(), "chaos reapers disabled") {
		t.Errorf("expected chaos-disabled warning, got stderr: %s", errOut.String())
	}

	// Streams intact (chaos gated off) and publishers produced
	// at least one stored message.
	var totalMsgs uint64
	for _, name := range []string{"SW_01", "SW_02", "SW_03"} {
		stream, err := js.Stream(context.Background(), name)
		if err != nil {
			t.Fatalf("stream %s missing after chaos-off run: %v", name, err)
		}
		info, err := stream.Info(context.Background())
		if err != nil {
			t.Fatalf("info %s: %v", name, err)
		}
		totalMsgs += info.State.Msgs
	}
	if totalMsgs == 0 {
		t.Error("expected publishers to store at least one message")
	}
}

func TestRunSwarmRejectsAdoptedStreamCapturingRogueTraffic(t *testing.T) {
	js := startTestServer(t)
	ctx := context.Background()
	const streamSubject = "sw.01.events.>"
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "SW_01", Subjects: []string{streamSubject, "rogue.untracked.>"},
		Retention: jetstream.LimitsPolicy, MaxAge: time.Minute,
	}); err != nil {
		t.Fatalf("create existing stream: %v", err)
	}

	plan := swarmPlan{
		Streams: streamGeneratorConfig{
			Count: 1, NamePrefix: "SW_", SubjectTemplate: "sw.%02d.events.>",
			Retentions: []string{"limits"}, MaxAgeMin: time.Minute, MaxAgeMax: time.Minute,
		},
		Publishers: []pubPoolConfig{{
			Role: "PUB", TargetPoolSize: 1, SpawnInterval: time.Millisecond,
			TTLMin: time.Second, TTLMax: time.Second, PublishInterval: time.Millisecond,
			SectorMin: 1, SectorMax: 1, EventTypes: []string{"temp"}, RogueCoreProb: 1,
		}},
	}
	snap, err := runSwarm(ctx, js, plan, false, newSwarmRNG(1))
	if err == nil || !strings.Contains(err.Error(), "rogue core subject") {
		t.Fatalf("runSwarm error = %v, want rogue namespace conflict", err)
	}
	if snap.JSPubOK != 0 || snap.CorePubOK != 0 || snap.RogueCore != 0 {
		t.Errorf("publishers ran before rogue namespace validation: %+v", snap)
	}
}
