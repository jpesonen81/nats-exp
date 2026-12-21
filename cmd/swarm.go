package cmd

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"
)

// swarmCmd represents the swarm command
var swarmCmd = &cobra.Command{
	Use:   "swarm",
	Short: "Run a randomized multi-stream JetStream swarm simulation",
	Args:  cobra.NoArgs,
	RunE:  runSwarmCmd,
}

var (
	swarmPlanFile         string
	swarmSeed             int64
	swarmDurationOverride time.Duration
	swarmAllowChaos       bool
)

func init() {
	rootCmd.AddCommand(swarmCmd)
	swarmCmd.Flags().StringVar(&swarmPlanFile, "plan", "swarm-plan.yaml", "path to swarm plan YAML file")
	swarmCmd.Flags().Int64Var(&swarmSeed, "seed", 0, "RNG seed for reproducible runs (0 = random)")
	swarmCmd.Flags().DurationVar(&swarmDurationOverride, "duration", 0, "override simulation.duration from the plan (e.g. 30s)")
	swarmCmd.Flags().BoolVar(&swarmAllowChaos, "allow-chaos", false, "allow chaos reapers to delete/purge streams (destructive; plan probabilities also apply)")
}

func runSwarmCmd(cmd *cobra.Command, args []string) error {
	if swarmDurationOverride < 0 {
		return fmt.Errorf("--duration must be >= 0, got %s", swarmDurationOverride)
	}
	plan, err := loadSwarmPlan(swarmPlanFile)
	if err != nil {
		return err
	}
	if swarmDurationOverride > 0 {
		plan.Duration = swarmDurationOverride
	}

	chaos := chaosEnabled(plan, swarmAllowChaos)
	fmt.Fprintf(cmd.OutOrStdout(),
		"plan %q valid: %d streams, %d publisher pool(s), %d subscriber pool(s), duration %s, chaos %v\n",
		plan.Name, plan.Streams.Count, len(plan.Publishers), len(plan.Subscribers), plan.Duration, chaos)

	if (plan.Streams.ChaosDeleteProb > 0 || plan.Streams.ChaosPurgeProb > 0) && !swarmAllowChaos {
		fmt.Fprintln(cmd.ErrOrStderr(), "warning: chaos probabilities are set but --allow-chaos was not passed; chaos reapers disabled")
	}

	ctx, stop := signalContext(cmd.Context())
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, plan.Duration)
	defer cancel()

	nc, js, err := connectJetStream(ctx, swarmServerURL(plan.NatsURL))
	if err != nil {
		return shutdownResult(ctx, err)
	}
	defer drainConn(nc)

	snap, err := runSwarm(ctx, js, plan, chaos, newSwarmRNG(swarmSeed))
	if err != nil {
		return swarmShutdownResult(ctx, err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Provisioned %d stream(s)\n", snap.StreamsProvisioned)

	fmt.Fprintf(cmd.OutOrStdout(),
		"Simulation complete: streams=%d streamErr=%d jsPubOK=%d jsPubErr=%d corePubOK=%d corePubErr=%d rogue=%d subAck=%d subNak=%d subAckErr=%d chaosPurges=%d chaosNukes=%d chaosErr=%d activePubs=%d activeSubs=%d\n",
		snap.StreamsProvisioned, snap.StreamErrors, snap.JSPubOK, snap.JSPubErr, snap.CorePubOK, snap.CorePubErr, snap.RogueCore,
		snap.SubAck, snap.SubNak, snap.SubAckErr, snap.ChaosPurges, snap.ChaosNukes, snap.ChaosErr, snap.ActivePubs, snap.ActiveSubs)
	return nil
}

func runSwarm(ctx context.Context, js jetstream.JetStream, plan swarmPlan, allowChaos bool, rng *swarmRNG) (swarmStatsSnapshot, error) {
	stats := &swarmStats{}
	streams, err := provisionStreams(ctx, js, plan.Streams, rng.NewRand(), stats)
	if err != nil {
		return stats.snapshot(), err
	}
	if hasRogueCorePublishers(plan.Publishers) {
		if err := validateRogueSubjectIsolationForStreams(ctx, js, streams); err != nil {
			return stats.snapshot(), fmt.Errorf("validate rogue core subject namespace: %w", err)
		}
	}
	var consumers *swarmConsumerSet
	if len(plan.Subscribers) > 0 {
		consumers, err = newSwarmConsumerSet()
		if err != nil {
			return stats.snapshot(), err
		}
	}
	stats.logEvent("Booting swarm simulation...")
	nc := js.Conn()

	var wg sync.WaitGroup
	reaperErrors := make(chan error, 3)
	if chaosEnabled(plan, allowChaos) {
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func(reaperID int) {
				defer wg.Done()
				if err := runChaosReaper(ctx, js, streams, stats, reaperID+1, rng.NewRand()); err != nil {
					reaperErrors <- fmt.Errorf("chaos reaper %d: %w", reaperID+1, err)
				}
			}(i)
		}
	}
	for _, cfg := range plan.Publishers {
		wg.Add(1)
		go func(cfg pubPoolConfig) {
			defer wg.Done()
			managePubPool(ctx, nc, js, streams, cfg, rng, stats)
		}(cfg)
	}
	for _, cfg := range plan.Subscribers {
		wg.Add(1)
		go func(cfg subPoolConfig) {
			defer wg.Done()
			manageSubPool(ctx, js, streams, cfg, rng, stats, consumers)
		}(cfg)
	}
	wg.Wait()
	close(reaperErrors)

	var errs []error
	for err := range reaperErrors {
		errs = append(errs, err)
	}
	if consumers != nil {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), swarmConsumerCleanupTimeout)
		if err := consumers.cleanup(cleanupCtx, js); err != nil {
			errs = append(errs, &swarmConsumerCleanupError{err: err})
		}
		cancel()
	}
	return stats.snapshot(), errors.Join(errs...)
}

// swarmServerURL resolves the effective server URL for a swarm run:
// explicit --server flag wins, then $NATS_URL, then the plan's
// nats_url, then the nats.go default.
func swarmServerURL(planURL string) string {
	if strings.TrimSpace(serverURL) != "" {
		return serverURL
	}
	if v := strings.TrimSpace(os.Getenv("NATS_URL")); v != "" {
		return v
	}
	if strings.TrimSpace(planURL) != "" {
		return planURL
	}
	return nats.DefaultURL
}

// swarmRNG is a factory for per-goroutine *rand.Rand instances
// seeded deterministically from a master PCG when --seed is set.
type swarmRNG struct {
	mu  sync.Mutex
	pcg *rand.PCG
}

func newSwarmRNG(seed int64) *swarmRNG {
	if seed == 0 {
		seed = int64(rand.Uint64())
	}
	s := uint64(seed)
	return &swarmRNG{pcg: rand.NewPCG(s, s^0x9e3779b97f4a7c15)}
}

func (r *swarmRNG) NewRand() *rand.Rand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return rand.New(rand.NewPCG(r.pcg.Uint64(), r.pcg.Uint64()))
}
