# NATS experimentations

## What's this about?

[NATS.io](https://nats.io/) is a cloud-native, open-source messaging and persistence system. This repository contains basic NATS client functionality implemented in Go.

## NATS server

The NATS server runs in Docker Compose using the `nats:2.15.4-alpine` image. The Compose configuration enables JetStream, which the `nats-exp publish` and `nats-exp consume` commands use.

Start the server:

```sh
docker compose up -d
```

The server is available to applications on the host at `nats://localhost:4222`. The HTTP monitoring endpoint is exposed on port `8222` at `http://localhost:8222`. To view server logs or stop the server:

```sh
docker compose logs -f nats
docker compose down
```

JetStream is enabled, but the current Compose configuration does not mount persistent storage. Stream data may be lost when the server container is removed.

## NATS CLI

The NATS CLI is a separate tool for manually publishing, subscribing, and managing a NATS server. See the [natscli project](https://github.com/nats-io/natscli) for installation instructions.

The [`natsio/nats-box` image](https://github.com/nats-io/nats-box) includes the NATS CLI and other NATS utilities. Using this Dockerized CLI with this project's Compose setup has not been tested; no CLI service is currently configured here.

## Run nats-exp

The CLI has two application commands. Neither currently uses positional arguments or has command-specific options:

| Command | Description |
| --- | --- |
| `nats-exp publish` | Creates `TEST_STREAM` if needed, then periodically publishes test messages. |
| `nats-exp consume` | Subscribes to `TEST_STREAM.*` and prints received messages. |

Both commands connect to `nats://foo:bar@127.0.0.1:4222` and require JetStream to be enabled. These connection settings are currently hard-coded.

Use `nats-exp --help` or `nats-exp <command> --help` for help. The root command also shows a `-t, --toggle` flag, which is a generated placeholder and currently has no effect.

Run `publish` and `consume` in separate terminals (tmux recommended).
