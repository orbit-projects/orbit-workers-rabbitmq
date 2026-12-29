# Changelog

All notable changes to Orbit Workers RabbitMQ are recorded here.

## [Unreleased]

### Added

- Added an opt-in live RabbitMQ integration test for confirmed publication, delivery, retry, and
  acknowledgment, including terminal dead-letter routing, using a dedicated disposable virtual
  host.

### Changed

- Unit tests now use the installed `aio-pika` message types and no longer replace the provider
  module in `sys.modules`.

### Documentation

- Document retry-delay effects on worker capacity and RabbitMQ acknowledgment timeout.
- Remove sibling-checkout setup commands from public development guides.
- Remove stale local test and build results from the development guide.

### Added

- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.

### Fixed

- Construct queue review results with Core's keyword-only `ControlResult` fields.
- Audit development dependencies in CI and set the pytest asyncio fixture scope explicitly.
