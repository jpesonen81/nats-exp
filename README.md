# NATS experimentations

## What's this about?

[NATS.io](https://nats.io/) is a cloud-native, open-source messaging and persistence system. This repository contains basic NATS client functionality implemented in Go.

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
