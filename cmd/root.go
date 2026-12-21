package cmd

import (
	"os"
	"strings"

	"github.com/nats-io/nats.go"
	"github.com/spf13/cobra"
)

// serverURL and streamName back the persistent --server/--stream flags.
var (
	serverURL  string
	streamName string
)

// rootCmd represents the base command when called without any subcommands
var rootCmd = &cobra.Command{
	Use:   "nats-exp",
	Short: "NATS testing grounds",
	// Runtime errors (e.g. connection failures) should not dump usage.
	SilenceUsage: true,
}

// Execute adds all child commands to the root command and sets flags appropriately.
// This is called by main.main(). It only needs to happen once to the rootCmd.
func Execute() {
	err := rootCmd.Execute()
	if err != nil {
		os.Exit(1)
	}
}

// defaultServerURL returns the NATS_URL environment variable when set,
// otherwise the nats.go default (nats://localhost:4222).
func defaultServerURL() string {
	if v := strings.TrimSpace(os.Getenv("NATS_URL")); v != "" {
		return v
	}
	return nats.DefaultURL
}

// resolvedServerURL returns the effective server URL: an explicit
// --server flag wins, otherwise defaultServerURL() (env or nats.go
// default). The flag's registered default is deliberately empty so
// credentials from NATS_URL are never echoed in --help output.
func resolvedServerURL() string {
	if strings.TrimSpace(serverURL) != "" {
		return serverURL
	}
	return defaultServerURL()
}

func init() {
	rootCmd.PersistentFlags().StringVar(&serverURL, "server", "",
		"NATS server URL (env: NATS_URL; default: "+nats.DefaultURL+")")
	rootCmd.PersistentFlags().StringVar(&streamName, "stream", defaultStreamName,
		"JetStream stream name")
}
