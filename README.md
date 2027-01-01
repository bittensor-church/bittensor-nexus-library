# Nexus

Opinionated event-driven actor framework for building Bittensor subnets. Thread-based concurrency, message-based flows.

## Prerequisites

- Python 3.14+
- [uv](https://docs.astral.sh/uv/) 0.13.4 or newer
- Node.js 24.22.1 (see `.node-version`), or patched Node 22.23.4+ / 26.12.1+

Nexus pins `bittensor-pylon-client` 2.3.1. The cat-images demo uses Pylon service 2.3.4;
see its [runbook](demos/cat-images/RUNBOOK.md) for main and archive network configuration.

The eMudhra certificate fix requires certifi 2026.10.19 or newer. The lockfiles include
updated certificate bundles, and security-sensitive packages bypass the normal dependency
update delay. Upgrade uv before syncing and refresh existing nox environments so they do
not keep an older uv executable. CI and demo images use uv 0.13.5.

## Setup

```sh
git clone https://github.com/bittensor-church/nexus-poc.git
cd nexus-poc
uv sync --all-groups
```

## Development

Full-project QA is run from the repository root through nox.

Type checks use Pyright with an external Node.js runtime. CI installs Node 24.22.1
from `.node-version`. Before running Nox locally, install that version with your
Node version manager and make sure it is selected on `PATH`:

```sh
node --version  # expected: v24.22.1
```

Patched Node 22.23.4+ or 26.12.1+ also work. Nox disables Pyright's bundled Node
wheel preference but does not enforce a local version. Keep a patched Node on
`PATH` to avoid Pyright's automatic Node download fallback when no runtime is
found. Local runtime updates are the developer's responsibility.

```sh
# Root lint, formatting check, type check, docs/shell checks
uvx nox -vs lint

# Root tests
uvx nox -vs test-3.14

# cat-images demo lint, formatting check, type check
uvx nox -vs cat-images-lint

# cat-images demo tests
uvx nox -vs cat-images-test
```

## mTLS configuration

The default `EnvAsyncPylonClientProvider` builds the async Pylon client used for validator→miner HTTP
communication. mTLS is enabled when both cert env vars are present; plain HTTP is used otherwise.

> **Note:** mTLS requires the validator to be a registered neuron with its public key on-chain. Cert
> generation and verification are tied to the validator's Pylon identity (`VALIDATOR_PYLON_IDENTITY_NAME`
> and `VALIDATOR_PYLON_IDENTITY_TOKEN`), so mTLS will not work without valid on-chain registration.

| Variable | Description |
|---|---|
| `VALIDATOR_MTLS_CERT_PATH` | Path to the validator TLS certificate |
| `VALIDATOR_MTLS_KEY_PATH` | Path to the validator TLS private key |
| `VALIDATOR_NEURONS_FILE` | Path to a local neurons JSON file — bypasses chain lookup, disables mTLS; intended for local dev only |
| `VALIDATOR_NEURON_CONNECTION_KEEPALIVE_EXPIRY` | Seconds an idle connection to a neuron stays pooled before being closed (default 60) |

## Callback checks

`AsyncHttpNeuronCommunicator` completes a request only when the neuron's callback carries output that matches the
output model. A subnet can add its own check with `callback_check`, for example that the output is signed by the
hotkey the request was sent to:

```python
def check_signature(request: Routed[Task], output: TaskResult) -> None:
    if not verify(output.signature, output.signed_fields(), request.target.hotkey):
        raise CallbackRejectedException("output is not signed by the target neuron")
```

A callback that fails gets an error reply (`400` for a malformed one, `403` for a rejected one) and the request keeps
waiting for a valid callback until its `total_processing_timeout`, so a forged callback can't end a request the real
neuron may still complete. With a check set, callbacks that report an error are rejected as well, since they can't be
verified. The check runs on the callback server thread and must be thread-safe.

## Validator wiring

`NexusValidator` discovers runtime components from `connect(...)` calls. Each source has at most one primary target and
any number of taps:

```py
self.connect(results, result_handler)  # The primary keeps the current context.
self.connect(results, result_handler, taps=[audit_log, metrics])
self.connect(subnet_clock.source, taps=[task.block_beat, weight_trigger.block_beat])
```

The primary receives the existing parent context. Each tap receives a distinct child context containing a snapshot of
the parent payload and user data. A taps-only connection broadcasts only to those children; it does not dispatch the
parent context.

The same roles are available in the flow DSL:

```py
from nexus.v1 import Flow, Targets

flow = (
    Flow.from_connectable(request_source)
    .then(worker, taps=[request_audit])
    .then(ok=response_sink, error=Targets(taps=[error_log, error_metrics]))
)
```

Plain positional and named targets are primaries. Use `Targets(primary=..., taps=[...])` for a named source that needs
both roles. Legacy `.then(a, b)` and iterable named-route values are invalid; use the explicit `taps=` forms instead.

## Context lifetime

Contexts are kept in memory until restart unless idle-context expiry is enabled. Deployed validators must pass a `context_ttl` that exceeds the longest gap between two uses of one context (retry delays, callback timeouts, gather windows spanning an epoch):

```py
super().__init__(settings, context_ttl=timedelta(hours=3))  # in a NexusValidator subclass
SubnetBuilder(nodes=nodes, context_ttl=timedelta(hours=3))
```

See "Context lifetime" in `docs/nexus.md` for details.

## Public API

Import Nexus public interfaces from the versioned API package:

```py
from nexus.v1 import Flow, NexusTask, NexusValidator, Source, Targets
```

Implementation modules live under `nexus._internal` and are not public API. Do not import from legacy paths such as
`nexus.actors`, `nexus.core`, `nexus.utils`, or `nexus.nexus_validator`.

## Project structure

```
src/nexus/
├── v1/                # Public versioned API facade
└── _internal/         # Implementation modules
    ├── core/
    │   ├── dsl/       # Flow DSL: nodes, pipes, flow definitions
    │   └── runtime/   # Event bus, actors, context store, serialization
    ├── actors/        # Built-in actors (retry, REST, task-result splitting, S3, etc.)
    ├── examples/      # Examples of actor usage
    └── utils/         # Shared utilities, including OpenRouter chat-completion helpers
demos/cat-images/      # Demo subnet package and Docker/localnet tooling
tests/                 # pytest suite (includes NexusTask wiring scaffolds in tests/nexus_task_test_setup.py)
```
