# NATS experimentations

## What's this about?

[NATS.io](https://nats.io/) is a cloud-native, open-source messaging and persistence system. This repository contains basic NATS client functionality implemented in Go.

## Local development setup

Prerequisites: Go 1.26 or newer and Docker with the Compose plugin. From the
repository root, run the tests and build the CLI:

```sh
go test ./...
go build -o nats-exp .
```

To try it against a local JetStream server, start NATS and publish a few
messages:

```sh
docker compose up -d
./nats-exp publish --count 3 --interval 100ms
```

Stop the server when finished with `docker compose down`. This preserves the
`nats-data` volume; see the NATS server section below for how to remove stored
messages.

The CI checks can also be run locally:

```sh
test -z "$(gofmt -l .)"
go vet ./...
go test -race ./...
```

## NATS server

The NATS server runs in Docker Compose using the `nats:2.15.4-alpine` image. The Compose configuration enables JetStream, which the `nats-exp publish` and `nats-exp consume` commands use.

Start the server:

```sh
docker compose up -d
```

The server is available to applications on the host at `nats://localhost:4222`. The HTTP monitoring endpoint is exposed on port `8222` at `http://localhost:8222`. Both ports are bound to the host's loopback interface only (the server runs without authentication). To view server logs or stop the server:

```sh
docker compose logs -f nats
docker compose down
```

JetStream is enabled with its store directory on the `nats-data` Docker volume, so stream data survives container restarts and `docker compose down`. Use `docker compose down -v` to also delete the volume and all stored messages.

## NATS CLI

The NATS CLI is a separate tool for manually publishing, subscribing, and managing a NATS server. See the [natscli project](https://github.com/nats-io/natscli) for installation instructions.

The [`natsio/nats-box` image](https://github.com/nats-io/nats-box) includes the NATS CLI and other NATS utilities. Using this Dockerized CLI with this project's Compose setup has not been tested; no CLI service is currently configured here.

## Run nats-exp

The CLI has two application commands:

| Command | Description |
| --- | --- |
| `nats-exp publish` | Creates the stream if needed, then periodically publishes test messages. |
| `nats-exp consume` | Ensures the stream exists, subscribes, and prints received messages. |

Both commands require JetStream to be enabled, and they can be started in either order.

Connection and stream settings are configurable:

| Flag | Description | Default |
| --- | --- | --- |
| `--server` (persistent) | NATS server URL; can also be set with the `NATS_URL` environment variable | `nats://127.0.0.1:4222` (or `$NATS_URL`) |
| `--stream` (persistent) | JetStream stream name | `TEST_STREAM` |
| `--subject` (`publish` only) | Subject to publish to | `<stream>.subj` |
| `--interval` (`publish` only) | Delay between messages (e.g. `500ms`) | random 1–5s |
| `--count` (`publish` only) | Publish this many messages, then exit | `0` (until interrupted) |
| `--message` (`publish` only) | Payload template; may contain `{seq}` and `{time}` (RFC 3339) | `Time 15:04:05` |
| `--subject` (`consume` only) | Subject to subscribe to | `<stream>.*` |
| `--max-messages` (`consume` only) | Exit after receiving this many messages | `0` (until interrupted) |
| `--from` (`consume` only) | Deliver policy: `all`, `new` (only messages published after start), or `last` | `all` |

An override outside `<stream>.*` is added to the stream's subjects automatically when the stream is provisioned (an existing stream is updated if needed), so overrides work on a fresh server.

For example: `NATS_URL=nats://localhost:4222 nats-exp --stream MY_STREAM publish`, or `nats-exp --server nats://user:pass@host:4222 consume`.

Finite runs: `nats-exp publish --count 3 --interval 10ms --message "hello {seq}"` publishes three messages and exits; `nats-exp consume --max-messages 2` prints the first two messages and exits. Add `--from new` to only receive messages published after the consumer starts.

The Compose server above runs without authentication, so no credentials are needed by default; pass them in `--server`/`NATS_URL` if you enable auth on your server.

Use `nats-exp --help` or `nats-exp <command> --help` for help. Both commands exit cleanly on Ctrl-C/SIGTERM.

Run `publish` and `consume` in separate terminals (tmux recommended).

## Swarm simulation

`nats-exp swarm` runs a randomized multi-stream experiment from a YAML plan: it provisions any number of streams (randomized retention/max-age per stream), runs publisher and subscriber pools whose workers spawn, churn, and expire, and optionally runs chaos reapers that delete/purge and respawn streams while traffic is flowing. All randomness comes from `math/rand/v2` and is reproducible with `--seed`.

```sh
nats-exp swarm --plan swarm-plan.yaml                 # plan-provided duration
nats-exp swarm --plan swarm-plan.yaml --duration 30s  # override duration
nats-exp swarm --allow-chaos                          # enable destructive chaos reapers
```

Flags: `--plan` (default `swarm-plan.yaml`), `--seed` (`0` = random, otherwise reproducible), `--duration` (override the plan's `simulation.duration`), `--allow-chaos` (chaos reapers run only with this flag *and* non-zero chaos probabilities in the plan; without it a warning is printed and streams are left untouched). On shutdown, any stream deleted by a reaper is restored using a separate cleanup deadline (15 seconds); the run returns an error if restoration cannot be confirmed.

When rogue-core traffic is enabled, plan subjects and effective provisioned stream subjects are checked to ensure they cannot capture the `rogue.untracked.*` namespace. Rogue messages use core NATS directly.

The plan file (see the committed `swarm-plan.yaml` for a full example) declares the simulation duration and NATS URL (`--server`/`NATS_URL` take precedence over the plan), the stream generator (count, name prefix, subject template with one `%d`, retentions, max-age range, chaos probabilities), and publisher/subscriber pools (target sizes, spawn intervals, worker TTLs, sector ranges, work/failure probabilities). The plan is strictly decoded and fully validated before anything connects — invalid durations, probabilities, or sector ranges fail fast with a specific error.

The run ends when the duration elapses or on Ctrl-C/SIGTERM (clean drain either way), deletes its run-scoped pull consumers after subscriber workers exit, and prints a counter summary (streams provisioned, JetStream/core publishes, rogue traffic, acks/naks, chaos purges/nukes, errors). Pre-existing consumers are not modified or deleted. A live dashboard and JSON metrics export are planned follow-ups.

**Deterministic RNG**: `--seed` now produces reproducible random assignments because pool and reaper RNGs are allocated in a fixed order before goroutines start, and each pool derives worker RNGs from its own seed. Assignments are invariant under differing goroutine startup order.

**Stream configuration preservation**: When a stream already exists, provisioning validates its retention against the plan's allowed policies and its max age against the plan's configured range. The stream's actual retention and max-age values are carried into the run's stream specs, so downstream chaos restoration and subsequent runs use the same configuration regardless of seed.
