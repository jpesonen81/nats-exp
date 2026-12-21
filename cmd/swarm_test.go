package cmd

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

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
