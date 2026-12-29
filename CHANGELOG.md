# Changelog

## [0.5.0](https://github.com/bedrock-python/grpc-client-kit/compare/grpc-client-kit-v0.4.1...grpc-client-kit-v0.5.0) (2026-12-29)


### Features

* support Python 3.15 ([#90](https://github.com/bedrock-python/grpc-client-kit/issues/90)) ([1746f10](https://github.com/bedrock-python/grpc-client-kit/commit/1746f102644022ab046a933fc1c8d66891e5375f))

## [0.4.1](https://github.com/bedrock-python/grpc-client-kit/compare/grpc-client-kit-v0.4.0...grpc-client-kit-v0.4.1) (2026-12-24)


### Bug Fixes

* end the client span of a stream that is cancelled and not drained ([#86](https://github.com/bedrock-python/grpc-client-kit/issues/86)) ([e35141b](https://github.com/bedrock-python/grpc-client-kit/commit/e35141b3fb810cb93e366a5fa653cfc2852ebb61))
* honour cancel() on a stream the retry layer may restart ([#83](https://github.com/bedrock-python/grpc-client-kit/issues/83)) ([9e228d8](https://github.com/bedrock-python/grpc-client-kit/commit/9e228d8eb08029f53dc3d7b2b8d682ec62fdf5e2))
* let any answer from the server close a half-open circuit ([#84](https://github.com/bedrock-python/grpc-client-kit/issues/84)) ([3854894](https://github.com/bedrock-python/grpc-client-kit/commit/38548947131017cf941eb3b5b4424bae968acd07))
* measure the health cache and the breaker's recovery on the monotonic clock ([#87](https://github.com/bedrock-python/grpc-client-kit/issues/87)) ([241b85e](https://github.com/bedrock-python/grpc-client-kit/commit/241b85e3215595dd7c740a79ffcd50b28df456c7))
* share one balancer between the clients a factory creates for a service ([#82](https://github.com/bedrock-python/grpc-client-kit/issues/82)) ([2c2a48a](https://github.com/bedrock-python/grpc-client-kit/commit/2c2a48a28aa8121ea7215beaf772753543614a36))

## [0.4.0](https://github.com/bedrock-python/grpc-client-kit/compare/grpc-client-kit-v0.3.0...grpc-client-kit-v0.4.0) (2026-09-14)


### Features

* a container-owned channel pool for the Dishka providers, shared by every upstream told to borrow it ([ecdc4e2](https://github.com/bedrock-python/grpc-client-kit/commit/ecdc4e264bdad2b80311f25bfd922ad15ea2db07)), closes [#31](https://github.com/bedrock-python/grpc-client-kit/issues/31)

## [0.3.0](https://github.com/bedrock-python/grpc-client-kit/compare/grpc-client-kit-v0.2.0...grpc-client-kit-v0.3.0) (2026-09-14)


### Features

* Prometheus collector for the metrics protocol and Dishka providers for the client lifecycle ([6dfdb44](https://github.com/bedrock-python/grpc-client-kit/commit/6dfdb44f2f818c6036f465844c96c2151ee511db)), closes [#28](https://github.com/bedrock-python/grpc-client-kit/issues/28)

## [0.2.0](https://github.com/bedrock-python/grpc-client-kit/compare/grpc-client-kit-v0.1.2...grpc-client-kit-v0.2.0) (2026-09-14)


### Features

* settings models for the environment, mirroring the dataclasses ([edffb5f](https://github.com/bedrock-python/grpc-client-kit/commit/edffb5fdcf934cecd5788a99e37064133383d9cd))

## [0.1.2](https://github.com/bedrock-python/grpc-client-kit/compare/grpc-client-kit-v0.1.1...grpc-client-kit-v0.1.2) (2026-09-07)


### Bug Fixes

* an around_call teardown cannot change a call's outcome, and shares its setup's context ([#20](https://github.com/bedrock-python/grpc-client-kit/issues/20)) ([27b5c83](https://github.com/bedrock-python/grpc-client-kit/commit/27b5c8348e7430169d86059cbde36218b206d0f1))

## [0.1.1](https://github.com/bedrock-python/grpc-client-kit/compare/grpc-client-kit-v0.1.0...grpc-client-kit-v0.1.1) (2026-09-06)


### Bug Fixes

* missing root exports, and three guides that described the wrong behaviour ([#17](https://github.com/bedrock-python/grpc-client-kit/issues/17)) ([b43d8cb](https://github.com/bedrock-python/grpc-client-kit/commit/b43d8cb390ebf3fa86a6049312e65de8baff8705))

## 0.1.0 (2026-08-13)

Initial release of grpc-client-kit.

### Features

* `ChannelPool` — channels pooled by their full identity (target, security, credentials, options, compression, interceptor chain); idle connections parked by gRPC core, health verdicts flag pooled channels
* `GrpcClient` — a cheap stub factory over the pool: picks a target, asks for the matching channel, hands out a stub
* `GrpcClientFactory` — maps one settings object onto the pool, balancer, health checker and per-target interceptor chains; eager settings validation, first-health-pass gate on entry, graceful `shutdown_grace` on exit
* Streaming-aware interceptors — one `around_call` async-generator seam expands into all four `grpc.aio` adapter classes, and write()-style streaming calls return promptly
* Canonical chain: logging, tracing, metrics, timeout, deadline budget, wait-for-ready, retry, circuit breaker — ordered so every layer sees what it needs
* Timeout as the budget of the whole call, divided between retry attempts rather than granted afresh to each one
* Deadline-budget propagation (`deadline` extra) — outgoing calls trimmed to what the caller's request has left
* Wait-for-ready policy per method, with an optional deadline requirement
* Retries with budget arithmetic, idempotency whitelists, jitter and retry metrics — and a warning when a native `retryPolicy` would multiply them
* Circuit breaker per method and per target — half-open trials, bounded LRU state with OPEN circuits pinned, rejections reported as `status="rejected"`, never `error`
* Client-side load balancing — round-robin, random, weighted; health-aware narrowing and passive quarantine that takes a target out of rotation on the first real transport failure
* Active `grpc.health.v1` monitoring (`health` extra) on the checker's own channels, with `wait_until_ready` and per-service probing
* Uniform observability — structured logs with sensitive-metadata redaction, Prometheus metrics, OpenTelemetry spans that parent correctly, all four RPC kinds covered
* `GrpcClientKitError` family separating the kit's own refusals from server failures, while RPC-shaped ones remain `AioRpcError`s
* Connectivity tuning in seconds — keepalive and reconnect backoff, part of channel identity
* TLS by default; zero-dependency core (`grpcio` only) — every integration is an opt-in extra
