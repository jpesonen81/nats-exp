# Agent guidance

## Project

`nats-exp` is a Go CLI for experimenting with NATS and JetStream. The `cmd`
package implements `publish`, `consume`, and the multi-stream `swarm`
simulation. The root README documents user-facing commands and plan options;
`swarm-plan.yaml` is the full swarm-plan example.

The project uses Go 1.26 (see `go.mod`). NATS connection settings accept
`--server` and `NATS_URL`; for swarm runs, precedence is `--server`,
`NATS_URL`, the plan's `simulation.nats_url`, then the NATS default.

## Development and validation

- Format Go changes with `gofmt`.
- Run `go test ./...` for the test suite. Tests that need NATS start an
  embedded JetStream server, so Docker Compose is not required for tests.
- Before finishing, run the CI checks when practical:
  `test -z "$(gofmt -l .)"`, `go vet ./...`, and `go test -race ./...`.
- `go build -o nats-exp .` builds the CLI; the resulting binary is ignored by
  Git.
- For manual NATS experiments, `docker compose up -d` starts a local
  JetStream server. It has no authentication and binds its ports to loopback.

## Behavioral invariants

- Swarm plans are strictly decoded and validated before connecting to NATS.
  Keep validation errors specific and fail invalid input explicitly.
- Chaos reapers can delete or purge streams only when both `--allow-chaos` is
  passed and the plan enables the corresponding probabilities. Treat chaos as
  destructive and keep it opt-in.
- A nonzero swarm seed must produce deterministic assignments. Use independent
  RNGs derived from stable labels/IDs rather than sharing a random source
  across goroutines.
- Preserve compatible existing stream settings when provisioning. Do not
  modify or delete pre-existing consumers; clean up only consumers owned by
  the current swarm run.
- Keep shutdown bounded and graceful. Restore streams deleted by chaos during
  cleanup, and surface cleanup failures rather than reporting false success.
- Keep rogue core-NATS traffic isolated from JetStream stream subjects.

## Roadmap exploration

The README identifies a live swarm dashboard and JSON metrics export as
possible follow-ups. These are ideas, not scheduled milestones or a prescribed
implementation order. Roadmap generation is important: explore multiple
approaches, including alternatives and new directions, and compare their user
value, technical tradeoffs, and incremental feasibility before recommending a
plan. Do not treat the dashboard/export pairing as the complete roadmap.

## Where to look

- `cmd/swarm.go`: swarm command orchestration, seed handling, and shutdown.
- `cmd/swarm_config.go`: YAML plan parsing and validation.
- `cmd/swarm_streams.go`, `cmd/swarm_consumers.go`: stream and consumer
  lifecycle.
- `cmd/*_test.go`: focused unit and embedded-server integration tests.
