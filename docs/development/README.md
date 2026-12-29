# Development

The package supports Python 3.11–3.14. Install Orbit Core and Orbit Workers from the package
sources configured for development, then run:

```bash
python -m pip install -e '.[dev]'
pytest
ruff check src tests
ruff format --check src tests
mypy
pip-audit --skip-editable --progress-spinner off
python -m build
```

Unit tests isolate broker boundaries and do not establish RabbitMQ behavior. The live test uses a
real broker to check confirmed publication, delivery, retry, acknowledgment, and terminal
dead-letter routing:

```bash
ORBIT_RABBITMQ_URL='amqp://user:password@localhost:5672/orbit-live-test' \
  pytest -m live tests/integration/test_rabbitmq_live.py
```

Use a dedicated disposable virtual host. The test creates uniquely named durable queues and an
exchange, then deletes those resources during cleanup. Do not point it at a shared or production
broker. The initial quorum group size is one for a single-node development broker; this does not
exercise replication or failover. Record the broker version and topology when reporting a live
check. The standard CI workflow does not configure a broker and skips this test.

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
