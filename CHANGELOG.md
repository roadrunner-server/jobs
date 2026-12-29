# Changelog

## 6.2.1 (2026-12-29)

### 🎯 Core

- 📦 **Dependencies**: Update `github.com/roadrunner-server/events` to `v1.1.1`, `github.com/roadrunner-server/endure/v2` to `v2.7.3`, `github.com/roadrunner-server/pool/v2` to `v2.1.1`, `github.com/roadrunner-server/api-go/v6` to `v6.1.1`, `github.com/prometheus/common` to `v0.75.0`, and `github.com/pandatix/go-abnf` to `v0.6.0`.

## 6.2.0 (2026-12-11)

### 🎯 Core

- ✨ **Driver health checks**: Check active queue drivers implementing optional `Status() (*status.Status, error)` during `/health` and `/ready` probes, returning `503` with joined driver errors when a driver reports unhealthy. See [PR #172](https://github.com/roadrunner-server/jobs/pull/172).
- 🐛 **Idle-worker readiness**: Restore `Ready()` to require at least one idle worker (`fsm.StateReady`) while preserving `IsActive()` in `Status()`, nil-pool guards, and driver health checks. See [PR #174](https://github.com/roadrunner-server/jobs/pull/174).
- 🐛 **OpenTelemetry trace headers**: Propagate job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #175](https://github.com/roadrunner-server/jobs/pull/175) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/goridge/v4` to `v4.0.2`, OpenTelemetry packages (`otel`, `otel/sdk`, `otel/trace`, `jaeger`) to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## 6.1.2 (2026-12-01)

### 🎯 Core

- 🐛 **Worker readiness**: Treat active workers as ready in `Ready()` checks and guard against a nil pool. See [PR #170](https://github.com/roadrunner-server/jobs/pull/170) and [roadrunner#2403](https://github.com/roadrunner-server/roadrunner/issues/2403).
- 📦 **Dependencies**: Update `goridge/v4` to `v4.0.1` and `pool/v2` to `v2.0.1`.

## [6.1.1](https://github.com/roadrunner-server/jobs/compare/v6.1.0...v6.1.1) (2026-11-27)

### 🐛 Bug Fixes

- **Concurrent pipeline declarations**: Serialize concurrent `Declare` calls for the same pipeline name so one declaration cannot replace or orphan another running driver. See [BUG #2438](https://github.com/roadrunner-server/roadrunner/issues/2438) and [PR #164](https://github.com/roadrunner-server/jobs/pull/164).
- **Automatic restart of declared pipelines**: Restore declared pipelines to their prior running state after a worker pool automatic restart. See [BUG #2440](https://github.com/roadrunner-server/roadrunner/issues/2440) and [PR #166](https://github.com/roadrunner-server/jobs/pull/166).
- **Declared pipeline restart error reporting**: Send an error to the plugin error channel when restarting a declared pipeline fails after a worker pool automatic restart. See [BUG #2439](https://github.com/roadrunner-server/roadrunner/issues/2439) and [PR #167](https://github.com/roadrunner-server/jobs/pull/167).
- **Graceful shutdown with running handlers**: Destroy worker pools during `Stop` without blocking on running handlers, so shutdown finishes within the grace period. See [BUG #2443](https://github.com/roadrunner-server/roadrunner/issues/2443) and [PR #168](https://github.com/roadrunner-server/jobs/pull/168).
- **Unstarted jobs on worker allocation timeout**: Retain unstarted jobs when worker allocation times out without acknowledging them. See [BUG #2447](https://github.com/roadrunner-server/roadrunner/issues/2447) and [PR #169](https://github.com/roadrunner-server/jobs/pull/169).

## [6.1.0](https://github.com/roadrunner-server/jobs/compare/v6.0.1...v6.1.0) (2026-11-25)


### Features

* support Redis pipelines in the Jobs configuration schema ([f59975a](https://github.com/roadrunner-server/jobs/commit/f59975aa1aa669dc1ab55279cc7db6b06711b4b4))

## Changelog

## Unreleased

- Accept Redis pipelines in the Jobs configuration schema. A driver can cancel an insert while the Jobs queue is full.
