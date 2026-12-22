# Future Directions for `nats-exp`

This is an exploratory roadmap, not a committed delivery schedule. `nats-exp` is
a local project experiment for now: make it easy to set up, run, and verify on a
developer's machine. Deployment and cloud hosting are out of scope for the
foreseeable future.

## Current baseline

`nats-exp` is a Go CLI for NATS and JetStream, with `publish`, `consume`, and a
plan-driven `swarm` simulation. Docker Compose provides a local JetStream server;
the tests use an embedded server. The swarm plan is strictly validated, runs can
be seeded for reproducibility, and destructive chaos is opt-in.

## Recommended order

### 1. Establish a dependable local setup

- Make the clone-to-first-run path explicit and verify it from a clean checkout:
  Go version, starting/stopping local NATS, running each command, and running tests.
- Keep the minimal and full swarm plans as working examples, including clear
  guidance about chaos and data-volume cleanup.
- Document configuration precedence and expected behavior in one place; avoid
  adding setup steps that require an account, hosted service, or cloud credentials.
- Keep formatting, vetting, tests, and race checks straightforward to run locally
  and in CI.

### 2. Improve the experiment workflow

Prioritize changes that help users create, run, and understand experiments on
their own NATS server:

- Add scenario examples for common JetStream and swarm behaviors.
- Improve actionable validation and runtime errors where users currently have to
  infer what went wrong.
- Consider recording enough run metadata (plan, seed, version, start/end time) to
  make results reproducible and comparable.

### 3. Grow observability incrementally

Several output approaches are viable; choose based on actual use rather than
starting with a web service:

| Approach | User value | Tradeoffs | Incremental fit |
|---|---|---|---|
| Keep and refine the terminal summary | Immediate visibility during a run | Limited for scripts and later analysis | Smallest step |
| Export structured JSON to stdout or a file | Easy automation, archival, and comparison | Requires a stable output schema and compatibility decisions | Good next step |
| Expose Prometheus metrics | Integrates with existing monitoring stacks | Adds an HTTP endpoint, metric lifecycle decisions, and operational/security concerns | Consider when users need live scraping |
| Build a live dashboard | At-a-glance view of active runs | Largest scope; requires a UI, transport, and decisions about where it runs | Defer until a concrete user need exists |

The README already identifies a live dashboard and JSON metrics as possible
follow-ups. Treat them as alternatives that can be staged, not a bundled or
preselected project.

### 4. Explore experiment and reliability improvements

Potential directions include broader integration scenarios, repeatable load
profiles, and clearer reporting of shutdown or cleanup outcomes. Evaluate each
against the project's existing requirements: deterministic seeded assignments,
bounded graceful shutdown, preservation of compatible stream settings, cleanup
only of run-owned consumers, and explicit opt-in for destructive chaos.

Avoid changing established behavior (for example, RNG allocation or stream
configuration handling) without a demonstrated gap and focused tests.

### 5. Keep the project local

Do not add deployment targets, hosted services, cloud accounts, or provider-
specific integrations to this roadmap. Revisit that boundary only if the project
goals change; there is no need to select or evaluate a hosting platform now.

## How to prioritize

Prefer work that improves local setup, correctness, repeatability, and usable
results before adding nonessential complexity. For each candidate, compare its user
benefit, implementation and maintenance cost, risks to current behavior, and
whether a smaller step can validate demand. This list is a starting point for
discussion, not a prescribed implementation order beyond establishing the local
baseline first.
