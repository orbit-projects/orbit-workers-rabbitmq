# Development

The package supports Python 3.11–3.14. Install the sibling contracts from a workspace checkout:

```bash
python -m pip install -e ../orbit-core -e ../orbit-workers
python -m pip install -e '.[dev]'
pytest
ruff check src tests
ruff format --check src tests
mypy
pip-audit --skip-editable --progress-spinner off
python -m build
```

Use deterministic fake AMQP surfaces for unit tests. A separately opted-in integration job should
exercise a disposable RabbitMQ service, including confirms, restart/redelivery, dead-letter routing,
retry ambiguity, and concurrent shutdown. Never point destructive tests at a shared or production
broker.
Unit tests use deterministic fake AMQP surfaces. They do not establish broker delivery, restart,
redelivery, dead-letter, or recovery behavior. The repository has a separately opted-in integration
job for a disposable RabbitMQ service; use hosted workflow results for CI status and record the
broker version and topology when reporting a live check.

## Release readiness

Before publishing, align the alpha version in `pyproject.toml`, `CHANGELOG.md`, and release notes.
CI installs the wheel and source distribution into separate temporary targets without resolving
dependencies and verifies imports from each target. Also inspect the archives, including the queue
adapter, optional Core plugin, dependency metadata, license, and typing marker. Verify clean
installation on CPython 3.11–3.14 and ensure standalone queue use does not require the optional Core
integration.

Review broker behavior against the README and operations guide. Confirm durable quorum work and
dead-letter queues, persistent mandatory publication, publisher confirmations, bounded prefetch,
and manual consumer acknowledgements. Retry must publish a persistent message with the incremented
attempt header and receive confirmation before the previous delivery is acknowledged. Check
terminal reject and malformed-message routing, and preserve the at-least-once boundary for process
crashes and ambiguous acknowledgements. Keep webhook guidance explicit: success is safe only after
confirmed publication, while an ambiguous outcome requires a retryable response and consumer-side
deduplication.

Verify configuration bounds for prefetch, quorum group size, and queue/dead-letter byte limits.
Document `reject-publish` backpressure behavior and queue capacity planning. Check topology changes
against the supported RabbitMQ versions and cluster layout; quorum replication, broker storage,
backups, TLS, credentials, monitoring, and dead-letter retention/replay are operator responsibilities.
Do not imply that the adapter runs a broker or tests deployment failover in its default suite.

Record fake-surface tests and hosted CI separately from disposable-broker integration evidence. A
provider-backed release check should identify RabbitMQ version, cluster and quorum placement, queue
limits, confirm behavior, restart/redelivery and dead-letter cases, retry ambiguity, and concurrent
shutdown. Never point destructive checks at a shared or production broker. List unverified broker
semantics and topology assumptions in release notes.
