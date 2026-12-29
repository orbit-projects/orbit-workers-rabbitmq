# Changelog

All notable changes to Orbit Workers RabbitMQ are recorded here.

## [Unreleased]

### Documentation

- Remove sibling-checkout setup commands from public development guides.
- Remove stale local test and build results from the development guide.

- Remove stale local test and build results from the development guide.

### Added

- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.

### Fixed

- Construct queue review results with Core's keyword-only `ControlResult` fields.
- Audit development dependencies in CI and set the pytest asyncio fixture scope explicitly.
