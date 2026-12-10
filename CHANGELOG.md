# Changelog

## [6.2.0](https://github.com/roadrunner-server/jobs/compare/v6.1.2...v6.2.0) (2026-12-10)


### Features

* **status:** check optional driver health in jobs status ([#172](https://github.com/roadrunner-server/jobs/issues/172)) ([e7d0a76](https://github.com/roadrunner-server/jobs/commit/e7d0a76af6583fecf04c11271863d22de80c174f))


### Bug Fixes

* **otel:** propagate trace headers case-insensitively and use noop fallback ([#175](https://github.com/roadrunner-server/jobs/issues/175)) ([5b7c636](https://github.com/roadrunner-server/jobs/commit/5b7c6364a7349258a2df492e76d93dbc5b9fad48))


### Reverts

* **status:** require ready worker in Ready check ([#174](https://github.com/roadrunner-server/jobs/issues/174)) ([853cf4e](https://github.com/roadrunner-server/jobs/commit/853cf4e8daf62443edeb3eec8fe4af186ce05ea3))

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
