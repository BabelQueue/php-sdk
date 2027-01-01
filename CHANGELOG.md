# Changelog

All notable changes to `babelqueue/php-sdk` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**).

## [Unreleased]

## [1.32.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description, keywords and the README introduction use the canonical BabelQueue wording.

## [1.32.0] - 2026-12-05

Implements ADR-0044 (DLQ-disabled fate) and ADR-0045 (a lone surrogate escape is poison) and vendors conformance 1.13.0.
Nothing on the wire changes and the envelope stays at `schema_version: 1`.

### Changed
- **Every terminal drop writes one warning (ADR-0044).** The `Consume\Dispatcher`'s drop, the `KafkaConsumer`'s poison
  commit with no DLQ producer (it used to commit silently) and its new bounded-retry drop all write
  `[babelqueue] Terminal drop: reason=<exhausted|unknown_urn|dead_letter_disabled> meta_id=... trace_id=... queue=...
  attempts=...` through the new `Consume\TerminalDrop` helper (`error_log` unless an `onDrop` is given; fields are cut on a UTF-8 character boundary). The `Dispatcher`'s
  `$onDrop` closure now receives the reason as a third argument (a closure that takes two arguments keeps working); it is
  `null` for a poison body under the explicit `delete` strategy, which is not a terminal drop. The default log line of the
  `Dispatcher` changed from `dropped a message (id ..., delivery ...): ...` to the format above.
- **The `dead_letter` strategy with no DLQ publisher is a logged terminal drop on Kafka too** (`reason:
  dead_letter_disabled`). `Dispatcher` used to rethrow it on Kafka, which left the record uncommitted for good. `fail` and
  `release` still rethrow there and are bounded by the `KafkaConsumer` below.
- **`KafkaConsumer::consume()` no longer leaves a failing record behind, and never retries it without end (ADR-0044,
  broker-bindings.md section 6.5 "No tiers and no DLQ").** Without a retry tier, a handler that throws gets the same
  record again in place, with the offset uncommitted in between, up to the new `maxAttempts` deliveries (default 3, at
  least 1; the count is at least the `bq-attempts` the record carries plus one). The first failures write nothing. At the
  bound the offset is committed after the record is *ended*: a `Dispatcher` with a `DeadLetterPublisher` writes it to
  `<topic>.dlq` (`dead_letter.attempts` = the count; each in-place delivery is handed to the Dispatcher with `attempts`
  raised by one, and the bound is the Dispatcher's own `maxAttempts`, lower or higher than the consumer's; only a Dispatcher cap of 0 falls back to the consumer's `maxAttempts`);
  any other handler gets one `exhausted` / `unknown_urn` warning (a terminal drop). Before, the record was left
  uncommitted once and the next successful record's commit silently moved past it (rdkafka commits the last received
  record), with no DLQ record and no log. The bound is off only with a `retryRouter:` (tiers exist and the router owns
  the retry; the record then stays uncommitted with a one-line `error_log` warning) or `maxAttempts: null`. The
  poison-only `deadLetterProducer` does not switch it off (it never receives a handler failure). New optional
  arguments: `maxAttempts`, `onDrop` (`fn(string $record, string $reason): void`), `retryRouter`; new
  `Dispatcher::hasDeadLetters()` and `Dispatcher::settleExhausted()`, and `KafkaMessage::withAttempts()`.
- **`KafkaRetryRouter::route()` raises `DeadLetterWriteFailed` when its retry / DLQ produce fails** (the producer's
  exception is `getPrevious()`), instead of the raw producer exception, so a consumer never counts a transient broker
  failure as a handler failure or drops the record. `BabelQueueException` (no tiers, a delay above the largest tier) is
  unchanged. A failed DLQ write stays unsettled (ADR-0044 section 5).
- A poison Kafka record with no DLQ producer, or whose topic cannot be named, is still committed but now with a
  `dead_letter_disabled` warning; the old "poison Kafka record was dropped" line is the detail of that record.
- Vendored conformance suite `tests/conformance` and the CI / release pin (`BQ_CONFORMANCE_VERSION`) moved from 1.12.0 to
  1.13.0. The `pulsar_exhaustion` / `version_gate_pulsar` runners assert `expect.outcome` only (`outcome_no_writer` left the
  suite), and the new `redis_layout.dlq_disabled` / `legacy_dlq_disabled` blocks are reported as `skip` (no Redis consumer).

### Added
- `BabelQueue\Consume\TerminalDrop`: the ADR-0044 record (`describe()`, `describeRaw()`, `log()`), with the three `reason`
  constants. Values taken from the body are stripped of control characters so a body cannot forge a log line.
- Tests pinning ADR-0045 (`LoneSurrogateTest`): the codec and the strict classifier refuse a lone surrogate escape anywhere
  in the body (PHP's `json_decode` already did), and accept valid pairs, the boundary code units and an escaped backslash.

## [1.31.1] - 2026-12-05

Vendors conformance 1.12.0 (a `redis_layout.reserve` version-gate block and a corrected `processing_sweep` fixture). No
source, wire or behaviour change: the core does not consume from Redis, so the runner keeps skipping the `redis_layout`
blocks and the envelope stays at `schema_version: 1`. The new `redis_layout.dlq_key` and `legacy_dlq_key` blocks (ADR-0043) are
reported as `skip` too (no Redis consumer; `dlq_key` carries a conformance exception for a publish-only Redis transport).

### Changed
- Vendored conformance suite `tests/conformance` and the CI / release pin (`BQ_CONFORMANCE_VERSION`) moved from 1.11.0 to
  1.12.0. `fetch.sh` is unchanged, so `BQ_FETCH_SH_SHA256` stays the same.

## [1.31.0] - 2026-12-03

### Changed
- **Requires PHP 8.3+** (was `^8.2`; ADR-0042). `composer.json` now requires `php: ^8.3`, and the CI matrix drops PHP 8.2.
- Dev dependency `phpunit/phpunit` is now `^11.5|^12.5` (PHPUnit 10 is no longer supported); the test suite runs on PHPUnit 11 and 12.

## [1.30.0] - 2026-11-22

Implements ADR-0040 (open `lang` tag): the producer schema's closed `lang` enum is replaced by the pattern
`^[a-z][a-z0-9-]*$` on both `meta.lang` and `dead_letter.lang`, so a new SDK (e.g. Rust) can emit its own tag without a
contract change. Nothing on the wire changes and the envelope stays at `schema_version: 1`; consumers were already
tolerant of any `lang` value (decode and re-emit are untouched).

### Added
- `SchemaValidator` supports the Draft-07 `pattern` keyword. A string that does not match is reported as
  `<path>: pattern` (`SchemaValidator::REASON_PATTERN_MISMATCH`). The pattern is read with JSON Schema / ECMA-262
  semantics (unanchored search; `^`/`$` inside the pattern are the anchors, and `$` does not match before a trailing
  newline). A pattern that cannot be compiled is a schema defect and throws a `LogicException` instead of silently
  accepting or rejecting every value.

### Changed
- Bundled `message-envelope.schema.json` and the vendored conformance suite are updated to conformance **1.11.0**
  (`unknown-lang` now passes the producer schema; new `malformed-lang` case). CI and release pin
  `BQ_CONFORMANCE_VERSION` to `1.11.0`.
- `SchemaValidator`: `lang: "rust"` (or any well-formed tag) is now valid; `"Rust 1"` is rejected with reason `pattern`
  rather than `not_in_enum`. Code that matched on `REASON_NOT_IN_ENUM` for `meta.lang` / `dead_letter.lang` must expect
  `REASON_PATTERN_MISMATCH`.

## [1.29.0] - 2026-11-11

Brings the opt-in payload validator (ADR-0024) to the K-17 Draft-07 subset behaviour pinned by conformance
v1.10.0 (section `payload_schema_keywords`). Only the optional `data` validation changes; the envelope stays at
`schema_version: 1` and nothing on the wire changes.

### Added
- `type` may be a **union list** (`["string", "null"]`): a value is valid when it matches any listed type, and the
  keywords of the matched type then apply. `integer` accepts every integral number (`1.0`).
- `maxLength` (Unicode code points, like `minLength`).
- **Registration warnings for unsupported keywords.** `MapProvider` and `DirProvider` report one warning per keyword
  outside the subset (`pattern`, `format`, `allOf`, `$ref`, `maximum`, ...) when a schema is first processed
  (`MapProvider` at construction, `DirProvider` when the file is first loaded). The sink is an optional
  `fn(string $message, string $pointer)` constructor argument (the codec's warning-sink shape); without one the
  process-wide `EnvelopeCodec::setWarningHandler()` handler is used, then `error_log()`; `warnings()` returns what was reported as `['pointer' => ..., 'keyword' => ...]` entries.
  The verdict is unchanged (the keyword is evaluated as absent). Annotation keywords (`$schema`, `$id`, `title`,
  `description`, `examples`, `default`, `$comment`, `x-*`) never warn. `PayloadValidator::unsupportedKeywords()` is
  the pure helper.

- `EnvelopeCodec::warningHandler()`: read-only getter for the handler installed with `setWarningHandler()` (additive;
  codec behaviour and the wire are unchanged).

### Fixed
- A non-finite `minLength` / `maxLength` (`NAN`, `INF`; only reachable from a hand-built schema, never from JSON) is
  ignored. The `(int)` cast used to turn it into `0`, so `maxLength: NAN` rejected every non-empty string (with a PHP
  warning). Matches the Go, Node, Python, Java and .NET validators.

### Changed
- **`const` / `enum` compare numbers by mathematical value**, recursively inside arrays and objects: `1`, `1.0` and
  `1e0` are equal, while `true` is never `1` and `"1"` is never `1`. Before, the comparison was strict (`const: 1`
  rejected `1.0`).
- Vendored conformance suite updated to v1.10.0.

## [1.28.0] - 2026-11-01

Implements ADR-0038 (OpenTelemetry semantic-conventions alignment) and ADR-0039 (standard metrics and the
dead-letter observer) for the PHP `Otel` module, and makes `KafkaTransport` and `StompTransport` carry a W3C
`traceparent` (R1-O3). Runs against conformance v1.9.0 (sections `span-shape`, `trace-id` and `metrics`, plus six
new `traceparent` cases). The envelope stays at `schema_version: 1`; nothing on the wire changes. This is a
**MINOR**.

### Changed (dashboard-breaking, ADR-0038 section 5)
- **Span names.** `Tracing::publish()` now emits `send <queue>` (was `publish <urn>`) and `Tracing::wrap()` emits
  `process <queue>` (was `process <urn>`). With no queue (blank) the name is the bare `send` / `process`. The URN is
  no longer in the span name; it is the `babelqueue.urn` attribute.
- **Producer destination.** `messaging.destination.name` on a producer span is the queue (was the URN), so a producer
  span and its consumer span share a destination.
- **`messaging.system`** is the value of the new `system:` argument (`'kafka'`, `'rabbitmq'`, `'aws_sqs'`, `'servicebus'`,
  `'pulsar'`, `'redis'`, `'activemq'`; any other value is written as given). Without it the value stays `babelqueue`.
- **New attributes.** `messaging.operation.type` and `messaging.operation.name` (`send` / `process`),
  `babelqueue.urn`, `babelqueue.schema_version`, `babelqueue.attempts`, `messaging.consumer.group.name` (only when
  `consumerGroup:` is given) and `error.type` (the class name of the error, on a failed publish or handler, next to the
  recorded exception and the error status). The producer now sets `messaging.message.id` and
  `messaging.message.conversation_id` as soon as the envelope is built, so a failed publish keeps them.

### Deprecated
- **Not passing `system:`.** The default `messaging.system = babelqueue` is deprecated; pass the broker name.
- **`messaging.operation` and `messaging.babelqueue.attempts`** are still written, next to their replacements, for
  this MINOR only. **The next MINOR removes both.**

### Added
- `Tracing::wrap()` and `Tracing::publish()` take the optional named arguments `system:` and `meter:`; `wrap()` also
  takes `consumerGroup:` and `logger:` (PSR-3). Existing calls are unchanged.
- `Tracing::SEMCONV_VERSION` (`1.44.0`) and `Tracing::SCHEMA_URL` (`https://opentelemetry.io/schemas/1.44.0`): create
  the tracer or meter with the schema URL to pin the semantic-conventions release.
- `BabelQueue\Otel\Metrics` (ADR-0039): `messaging.process.duration` (histogram, `s`), `messaging.client.sent.messages`,
  `messaging.client.consumed.messages`, `babelqueue.retries` and `babelqueue.dlq.messages` (counters, `{message}`),
  recorded through an `open-telemetry/api` `MeterInterface` (still a `suggest` dependency). `Tracing::wrap()` /
  `Tracing::publish()` record them when given a `meter:`; with none nothing is recorded. Attributes are
  `messaging.system`, `messaging.operation.name`, `messaging.destination.name` (when the queue is known) and
  `error.type` (on failure) only; no URN, id, `trace_id`, attempts or dead-letter reason.
- `BabelQueue\Contracts\DeadLetterObserver` (no OpenTelemetry import): told once per dead-letter record the SDK wrote,
  after the write was confirmed, with the source queue (`meta.queue`, without the topic prefix), the DLQ and the reason. Optional `observer` constructor
  argument on `Consume\DeadLetterPublisher` (`publish` and `publishRaw`), `Transport\KafkaRetryRouter` (attempts
  exhausted) and `Transport\KafkaConsumer` (poison record). A failed write never calls it, and an observer that
  throws is logged with `error_log` and ignored, so it cannot change the settle outcome. `Metrics` implements it:
  `new DeadLetterPublisher($transport, observer: new Metrics($meter, 'kafka'))` counts `babelqueue.dlq.messages`.
- `KafkaTransport` and `StompTransport` implement `HeaderPublisher`: `publishWithHeaders()` writes the headers as
  Kafka record headers / STOMP custom headers beside the `bq-` / `bq_` projection (which wins a key collision), never
  inside the envelope. `Tracing::publish()` now propagates a `traceparent` over both, so a consumer starts its span as a
  true child. Artemis bridges the STOMP header to an AMQP 1.0 application-property and a JMS string property.
- `KafkaTransport::publishWithHeaders()` never takes the eight reserved `bq-` contract headers (`bq-job`, `bq-trace-id`,
  `bq-message-id`, `bq-schema-version`, `bq-source-lang`, `bq-attempts`, `bq-delay`, `bq-original-topic`) from the
  carrier, so a rider cannot redirect a record's retry chain; `StompTransport::publishWithHeaders()` drops the `bq_*`
  family and the frame-level headers (`destination`, `content-length`, `content-type`, `correlation-id`, `receipt`,
  `transaction`, `_AMQ_SCHED_DELIVERY`, `JMSType`).
- `Metrics::shared()`: the static `Tracing::publish()` path creates the instruments once per meter and system.
- `Tracing::traceIdOf()` takes an optional PSR-3 `LoggerInterface` and warns, once per distinct value, when it hashes a
  non-UUID `trace_id` (the value itself is still preserved and forwarded unchanged).
- Tests: `tests/Otel/MetricsTest.php`, `tests/DeadLetterObserverTest.php` (all three write paths, against fake
  producers, so no `ext-rdkafka`), the `span-shape`, `trace-id` and `metrics` runners in
  `tests/BehaviourConformanceTest.php`.

### Fixed
- **`Tracing::traceIdOf()` hashed differently from the other SDKs for a UUID with a trailing newline.** The PCRE `$`
  also matches before a final `\n`, so `"<uuid>\n"` was decoded as a UUID; the match is now anchored with `\z`, so it is
  hashed like the other five SDKs (GR-5). Pinned by the `trace-id` cases `uuid-with-trailing-newline-is-hashed` and
  `uuid-without-hyphens-with-trailing-newline-is-hashed`.
- **`Tracing::remoteParentFromHeaders()` accepted an upper-case `traceparent` flags field** (`...-0A`) because the
  `open-telemetry/api` 1.10 propagator only checks `ctype_xdigit`. The header is now checked against the lower-case W3C
  structure first (`\A...\z`), so such a header, and one with a trailing newline, is ignored and the consumer falls back
  to the `trace_id`-derived parent. Pinned by the `traceparent` case `uppercase-flags-ignored`.

### Compatibility
- A dependency-light core: `open-telemetry/api` stays a `suggest` / `require-dev` package, and nothing outside
  `src/Otel/` loads it (`DeadLetterObserver` is a plain interface).
- `KafkaRetryRouter` copies the inbound `traceparent` / `tracestate` onto the retry and requested-delay records (nothing
  else from the inbound headers), so a retried delivery stays a child of the producer span, like Go, Java and Python.

## [1.27.0] - 2026-10-26

Implements ADR-0037 decision 1 (the version-gate settle rule, Pulsar §5.7) for the PHP core against conformance
v1.8.0 (new sections `version_gate_pulsar`, `version_gate_sqs`, `version_gate_artemis`). The envelope stays at
`schema_version: 1`. This is a **MINOR** with a behaviour change.

### Behaviour changes
- **A version-gated Pulsar delivery is settled on its first delivery (ADR-0037 decision 1).** A delivery whose
  `bq-schema-version` property is present, non-blank and not `"1"` used to take the `Dispatcher`'s unknown-URN
  path, so under `fail` / `release` it was retried through the bounded `maxAttempts` re-publish before the terminal
  decision. It now never reaches a handler, an unknown-URN decision or a retry, whatever `bq-attempts`, the
  redelivery count or `maxAttempts` say: `on_unknown_urn: delete` acks and drops; with no `DeadLetterPublisher`
  (or a queue that cannot be named) it acks, drops and logs through `$onDrop` (the `dead_letter` strategy degrades
  to `delete` the same way); otherwise the **raw record** (the body byte for byte, no `dead_letter` block, no
  ADR-0035 wrapping; the incoming routing properties ride on it except `bq-attempts` and `bq-schema-version`) is
  written to `<queue>.dlq` and the delivery is acked. The record used to be the `{"raw": ...}` envelope with a
  `dead_letter` block, `reason: "unknown_urn"`. `fail` and `release` behave alike (a version-gated delivery is
  never released). A failed write throws `DeadLetterWriteFailed`, so `PulsarConsumer::consume()` negatively
  acknowledges the delivery (unsettled, never acked, never a retry copy); the gate rejects the redelivery again,
  so the write is retried. The gate reads only the configured strategy. Kafka is out of scope (a version-gated
  Kafka record keeps the unknown-URN path).

### Added
- `DeadLetterPublisher::publishRaw()`: writes a raw, unannotated record to `<queue>.dlq`.
- `tests/VersionGateConformanceTest.php`: `version_gate_pulsar` runs through the real `PulsarConsumer` and
  `Dispatcher`; `version_gate_sqs` and `version_gate_artemis` are reported as `skip` citing ADR-0037 (the
  `SqsTransport` and `StompTransport` only produce and have no consumer). `version_gate_asb` is absent from the
  results (no Azure Service Bus binding, ADR-0021).

### Changed
- The vendored conformance suite and the workflow pin move to conformance v1.8.0.

## [1.26.0] - 2026-10-25

Implements ADR-0036 decisions 3, 4 and 8 for the PHP core against conformance v1.7.0 (new sections
`identity_verdict` and `pulsar_exhaustion`). The envelope stays at `schema_version: 1`. This is a **MINOR**
with behaviour changes, listed first.

### Behaviour changes
- **`Consume\Dispatcher` default `maxAttempts` is now `3` (was `0`, no cap).** The value is the total number of
  deliveries a message gets, the first included; `0` is still accepted and means no cap. With a
  `DeadLetterPublisher`, a handler that keeps throwing is now dead-lettered (`reason: "failed"`) at its third
  delivery, and `on_unknown_urn: fail` / `release` of an unknown URN stop at the third delivery too (`reason:
  "unknown_urn"`); before, both were redelivered without limit. A deployment that relied on no cap must pass
  `maxAttempts: 0`.
- **Pulsar: a `Dispatcher` without a `DeadLetterPublisher` now acknowledges, drops and logs a message whose
  handler keeps failing at the cap** (it used to redeliver it forever). Only a `PulsarMessage` is dropped: for
  Kafka and for any other `ConsumedMessage` implementation the exception is still rethrown. The drop is logged through the new
  `$onDrop` constructor argument (`fn(ConsumedMessage $message, string $why): void`); the default is
  `error_log`, never with the body.
- **`on_unknown_urn: dead_letter` with no publisher now logs the drop** (unknown URN, and a poison body); it used
  to ack silently.
- **Kafka (`Dispatcher` over `KafkaConsumer`): the `Dispatcher` never drops.** At the cap without a publisher it
  rethrows (the `KafkaRetryRouter` or the consumer decides); with a publisher it dead-letters to `<topic>.dlq`.
  With the new default cap, a `Dispatcher` with a publisher dead-letters a Kafka record at its third delivery,
  before a `KafkaRetryRouter` with its default `maxAttempts` of 5. Pass `maxAttempts: 0` (or no publisher) to the
  `Dispatcher` to leave the cap to the router.
- **Poison and identity-less bodies take their own route (ADR-0036 decisions 3 and 4).** A body that does not
  decode, has a wrong-typed member, or has neither a valid `job` nor a valid `urn` (the `identity_verdict`
  table, the same as `kafka_poison`) never reaches a handler and is no longer an "unknown URN": with a publisher
  it is written to `<queue>.dlq` as the ADR-0035 record (`reason: "poison"`, no retry; before, a body with no
  `meta.queue` went to `default.dlq`, and with `fail`/`release` it was redelivered without limit); `delete`
  drops it; with no publisher `fail`/`release` take the bounded path above and `dead_letter` drops (Pulsar) or
  rethrows (Kafka). A Pulsar body that carries `"data": []` (an empty JSON list instead of `{}`) is now poison,
  as on Kafka.
- **`dead_letter.attempts` is the counted value** for the records the `Dispatcher` writes on exhaustion
  (`failed`, and the new `unknown_urn` cap): the reconciled attempts plus one for the current delivery, the value
  compared with the cap (it used to be the delivered value, one lower). A direct dead-letter (`on_unknown_urn:
  dead_letter`, poison) keeps the delivered value.

- **The DLQ is `<consumer queue>.dlq`, never `default.dlq` (ADR-0036 decision 3).** The target comes from the
  consumer's own queue / topic (`PulsarMessage::queue()`), not from the envelope's `meta.queue`: a producer may have
  written any `meta.queue` (`EnvelopeCodec::make()` defaults it to `default`) onto a message that reached another
  topic, and that name must not pick the DLQ. `dead_letter.original_queue` is the envelope's `meta.queue` when
  present, else the consumer's queue. When the consumer's queue is unknown and a publisher IS set, the `Dispatcher`
  applies the section 6.5 degrade on Pulsar and Kafka alike: acknowledge / commit, drop and log, no rethrow (a rethrow
  would redeliver a record that can never be addressed and wedge the partition). With no publisher at all the earlier
  rule stands (dropped and logged on Pulsar, rethrown on Kafka). Kafka follows the same rule:
  `KafkaMessage` now implements `HasQueue` and carries the topic its `KafkaConsumerClient` reported (the optional
  `topic` key of the `receive()` frame; `KafkaMessage::queue()` / the new 6th constructor argument). Behaviour
  change for Kafka: over `KafkaConsumer` the DLQ used to be the envelope's `meta.queue` (so `meta.queue: "default"`
  wrote `default.dlq`); it is now `<topic>.dlq`. The topic is the frame's `topic`, else `KafkaConsumer`'s `$topic`
  argument, else the client's single subscribed topic (`KafkaSubscriptionDescriptor`); a multi-topic subscription with
  no frame topic is ambiguous, and then the `Dispatcher` (with a publisher) commits, drops and logs the message instead of
  rethrowing. A deployment that relied on `default.dlq` must pass `queue:` to `PulsarConsumer` / report the `topic`
  from its `KafkaConsumerClient` (or use a client that reports its topic). Calling `DeadLetterPublisher::publish()` directly: a given `$queue` now wins over `meta.queue`, and a
  message with neither throws a `BabelQueueException` instead of writing `default.dlq`.
- **The Pulsar DLQ record keeps the incoming route.** `PulsarTransport` now implements `HeaderPublisher`
  (`publishWithHeaders()`, headers merged over the `bq-` projection; no headers is exactly `publish()`), and the
  `DeadLetterPublisher` carries the incoming message properties (`bq-job`, ... except `bq-attempts` and
  `bq-schema-version`) of a `PulsarMessage` onto the record, so a redrive routes it where the original was routed.
- **A failed dead-letter write is a nack, not a retry copy.** `DeadLetterPublisher::publish()` now throws
  `Consume\DeadLetterWriteFailed` when the transport fails, and `PulsarConsumer::consume()` negatively acknowledges the
  original (broker-bindings §5.5) instead of re-publishing it with `bq-attempts` + 1.
- **Pulsar retry is a re-publish (ADR-0036 decision 1, the Go model).** A negative acknowledgement advances
  Pulsar's redelivery count only on `Shared` / `Key_Shared`; on `Exclusive` / `Failover` it does not, so the cap
  was never reached. `PulsarConsumer::consume()` (new `PulsarConsumer::retry()`) now re-publishes a failed message
  to the same topic with `bq-attempts` + 1 (an envelope's top-level `attempts` kept in sync; a poison or
  version-gated body keeps its exact bytes and properties) and acknowledges the original, whatever the
  subscription type; a failed re-publish negatively acknowledges the original. The consumer **derives** the
  producer and the topic itself (explicit `retryProducer:` / `queue:` win for what they name): the producer is
  the client when it also implements `PulsarWebSocketClient`; the topic comes from the new optional
  `PulsarConsumerDescriptor` (`topic()`, `subscriptionType()`) on the client, else from the frame's `topic` key.
  The copy goes to the **full topic name the message was read from** (`PulsarMessage::topic()`); a local name is
  completed only with an explicit `tenant:` and `namespace:` (never a guessed `public/default`), and otherwise the
  retry throws (a nack on `Shared` / `Key_Shared`).
  When no producer can be derived the retry would be a nack, which is correct on `Shared` / `Key_Shared` only, so
  the `PulsarConsumer` constructor **fails closed** (below). See the README section "Pulsar consumer: retry, queue
  name and subscription type".
- **`new PulsarConsumer($client)` derives its retry producer, and fails closed only for a custom client that gives the SDK
  nothing to derive it from.** A negative acknowledgement advances Pulsar's redelivery count only on
  `Shared` / `Key_Shared`, and a `PulsarWebSocketConsumerClient` cannot ask the broker which type a subscription has, so an
  unknown type is treated as `Exclusive` (Pulsar's default) and a nack-only retry would never reach `maxAttempts`. So
  the producer is taken, in order, from: `retryProducer:`; the client itself when it also implements
  `PulsarWebSocketClient`; or a `PulsarWebSocketProducer` on the Pulsar WebSocket service named by `serviceUrl:`
  (token: `serviceAuthToken:`) or by the client's optional `PulsarServiceEndpoint` (`serviceUrl()`, `authToken()`); the
  producer endpoint is the same host, `/ws/v2/producer/persistent/<tenant>/<namespace>/<topic>`, with tenant, namespace
  and topic from the consumer's real full topic, never guessed. **The SDK's own client, the new
  `PulsarWebSocketSubscription`, implements all of this: `new PulsarConsumer(new PulsarWebSocketSubscription($url,
  $topic, $subscription))` needs no further argument and the cap holds on `Exclusive` / `Failover`.** Who is affected
  (the constructor throws a `BabelQueueException` naming the way out): your own `PulsarWebSocketConsumerClient`
  adapter that is none of the above, with no `retryProducer:`, no `serviceUrl:` and no declared `Shared` /
  `Key_Shared` subscription; the SDK cannot know its service URL. The fix is one of: switch to
  `PulsarWebSocketSubscription`; pass `serviceUrl:` (and `serviceAuthToken:` on an authenticated cluster) or let the
  adapter implement `PulsarServiceEndpoint`; pass `retryProducer:`; or pass `subscriptionType: 'Shared'` (or
  `'Key_Shared'`) if that is what the subscription is, which keeps the nack retry.
- **A derived producer must know the topic it re-publishes to, at setup.** On an `Exclusive` / `Failover` / unknown
  subscription the constructor now also throws when the retry topic cannot be known: the client reports no full topic
  (`PulsarConsumerDescriptor::topic()`), and `$queue` + `$tenant` + `$namespace` were not all given. If your adapter puts the
  FULL topic name in every frame's `topic` key, say so with `topicFromFrame: true`. (Before, the first failing handler
  would throw out of `consume()` instead.) A known `Shared` / `Key_Shared` subscription never needs the topic.
- A poison body that the lenient codec can still decode (for example a wrong-typed `trace_id`) no longer lends
  its body `attempts` to the count: a poison body counts `bq-attempts` and the redelivery count only.

### Added
- `Consume\DeadLetterWriteFailed` is no longer `final`, so the Laravel adapter can extend it later.
- `Transport\PulsarWebSocketSubscription`: the SDK's own Pulsar WebSocket consumer client (receive / acknowledge /
  negative acknowledge over `/ws/v2/consumer/persistent/<tenant>/<namespace>/<topic>/<subscription>`, base64 payload
  decoded, a read window that returns null when idle, reconnect on the next call after a broken connection). It
  implements `PulsarConsumerDescriptor` and `PulsarServiceEndpoint`, so `new PulsarConsumer($subscription)` just works.
- `Transport\KafkaSubscriptionDescriptor` (optional, on a `KafkaConsumerClient`: `subscribedTopics()`) and a trailing `$topic` argument
  on `KafkaConsumer`: where the consumer's topic comes from when a record frame carries none (see "Behaviour changes").
- `Transport\PulsarWebSocketProducer`: a dependency-free Pulsar WebSocket producer (RFC 6455 over `stream_socket_client`,
  `ssl://` for `wss` / `https`, optional bearer token): one `publish()` opens the producer endpoint of the full topic,
  sends one frame and waits for `{"result":"ok"}`; any other outcome throws. Optional `Transport\PulsarServiceEndpoint`
  interface (`serviceUrl()`, `authToken()`) and a trailing `serviceUrl:` argument on `PulsarConsumer`; no existing
  signature changed.
- `PulsarConsumer` takes the queue it reads (`new PulsarConsumer($client, queue: 'orders')`, the topic's local
  name), or the client adapter adds an optional `topic` key to the frame `receive()` returns, plus the optional
  `retryProducer`, `tenant` (default null), `namespace` (default null) and `subscriptionType` arguments for the retry re-publish, and the optional
  `PulsarConsumerDescriptor` interface a client adapter implements to report its topic and subscription type. The queue is exposed as
  `PulsarMessage::queue()` (new `Contracts\HasQueue`; the message also exposes `properties()` through the new
  `Contracts\HasMessageProperties`, and `topic()`).
- `Codec\StrictBodyClassifier::isPoison()`, the binding-independent name for the strict body verdict
  (`identity_verdict`); it delegates to `KafkaBodyClassifier`.
- `DeadLetterPublisher::publish()` takes optional `$attempts` (the `dead_letter.attempts` value) and `$queue`
  (used when the message has no `meta.queue`); `DeadLetterPublisher::resolveQueue()` says which queue a message
  would use, or null when none can be named.
- Conformance runners for `identity_verdict` (97 cases) and `pulsar_exhaustion` (29 cases); the vendored suite
  and the workflow pins move to conformance v1.7.0.

## [1.25.0] - 2026-10-24

Implements ADR-0033 / ADR-0034 for the PHP core against conformance v1.6.0. The envelope stays at
`schema_version: 1`; `conformance-known-gaps.json` is now empty.

### Changed
- Poison DLQ record shape follows ADR-0035 (no code change: `PoisonBody` already splices strict objects byte-for-byte and wraps the rest, base64 + `raw_encoding` only for invalid UTF-8). `BehaviourConformanceTest` now runs the `poison_dlq` conformance section (43 cases).

### Fixed
- **Kafka poison quarantine never throws (ADR-0034 section 10).** `KafkaConsumer` wrote the poison copy through
  `json_encode`, which threw on invalid UTF-8 or `1e400` and crash-looped the worker without committing. The copy is
  now built by `DeadLetter\PoisonBody`: a JSON-object body is written byte-for-byte with the `dead_letter` block
  spliced in (so `{}` stays `{}` and big integers stay exact); anything else is wrapped as `{"raw": ...}`, with
  non-UTF-8 bytes as base64 plus `raw_encoding: "base64"` (additive, ADR-0009). `Consume\DeadLetterPublisher`
  uses the same helper.

### Added
- `SqsTransport::publish($payload, $queue, $delaySeconds)` sets `DelaySeconds` (max 900; a `BabelQueueException`
  on FIFO queues or above 900) and `SqsTransport::release()` issues `ChangeMessageVisibility`.
  **`SqsClient` gains a `changeMessageVisibility()` method** - custom `SqsClient` adapters must implement it.
- `RedisTransport::publishDelayed()` writes `ZADD <prefix><queue>:delayed <floor(now)+ceil(delay)> <payload>`
  (integer epoch seconds, no notify token); `RedisTransport::delayedScore()` exposes the pure score rule.
- `KafkaRetryRouter::DEFAULT_RETRY_TIERS_MS` (`[5000, 30000, 300000, 1800000]`, opt-in) and an optional
  `$delayMs` on `KafkaRetryRouter::route()` for a deliberate deferral (smallest sufficient tier, `bq-delay` =
  the requested delay; a delay above the largest tier raises).
- `PausableKafkaRetryConsumerClient`: when the consumer client supports it, `KafkaRetryConsumer` waits with
  pause/resume so the poll loop is not blocked.
- `KafkaBodyClassifier` classifies a raw record value as `ok` / `no_identity` / `poison` exactly as the
  `kafka_poison` conformance section requires.
- **`KafkaConsumer` quarantines unusable bodies (ADR-0034 section 10).** After the section 6.7 version gate, a
  record whose body has no usable identity (`no_identity` and `poison` share one fate) is never handed to the
  handler: with the new optional `?KafkaProducer $deadLetterProducer` / `$dlqSuffix` constructor arguments it
  is written to `<topic>.dlq` with `dead_letter.reason = poison` (original key and headers preserved) and then
  committed; without a producer it degrades to commit + drop (section 6.5). `receive()` returns `null` for such
  a record. A failing DLQ write does not commit and the exception propagates, so the record is redelivered.
  `KafkaConsumerClient::receive()` may now return an optional `topic`. (Superseded in this release: the
  `meta.queue` / `default` fallback is gone, a poison record from a client that reports no topic makes
  `KafkaConsumer` throw `BabelQueueException` and commit nothing, so the partition does not silently feed
  `default.dlq`; see "The DLQ is `<consumer queue>.dlq`" above.)
- `SqsTransport::MAX_VISIBILITY_TIMEOUT_SECONDS` (43 200).
- `Consume\Dispatcher` takes an optional `$onRetry` closure `(ConsumedMessage, int $delaySeconds, Throwable)`,
  called when a handler throws and the message is not dead-lettered, so a transport release can apply the
  backoff (e.g. `SqsTransport::release()`); without it nothing changes.
- Opt-in retry backoff for the consume path (ADR-0034 section 9): `Consume\RetryBackoff`
  (`retry_backoff`, `retry_backoff_multiplier`, `retry_backoff_max`, `retry_jitter` = `none|full`) and
  `Dispatcher::retryDelaySeconds()`. Defaults (no backoff) keep the previous behaviour. Not applied on Kafka.

### Changed
- `SqsTransport::release()` clamps the visibility timeout to SQS's 12 h limit (an unbounded backoff delay
  would otherwise be rejected by SQS) and never sends a negative value.
- **`KafkaRetryConsumer` follows broker-bindings.md section 6.4.** The wait target is
  `record.timestamp + tier_ms` clamped to `[now, now + tier_ms]` (a record already older than its tier moves
  at once), and the record is re-injected to `bq-original-topic` byte-for-byte (value and key are not decoded
  or re-encoded); only `bq-delay` and `bq-original-topic` are dropped, every other header (including
  `traceparent`) is kept. The offset is committed only after the write is acknowledged.
  `KafkaRetryConsumerClient::receive()` may now return `timestamp_ms` and `key`.
- Retry topics are `<topic>.retry.<n>` with `n` the 1-based tier index and the attempt-to-tier rule
  `min(attempts_before, N-1) + 1` (already on `main`; see the 1.x migration note below). **Old
  `.retry.<delayMs>` topics must be drained before upgrading.**
- Recommended operations setting: create the retry topics with `message.timestamp.type=LogAppendTime` so the
  wait target is not skewed by producer clocks (SHOULD, section 6.4).

## [1.24.0] - 2026-10-19

Implements ADR-0032 (conformance packaging, results format, ASCII trim and the non-string `job` rule).
The envelope stays at `schema_version: 1`.

### Added
- The conformance runners cover every v1.5.0 section and write `results.json` (ADR-0032 section 2); CI
  validates it and the release attaches it as an asset.
- **Conformance known-gaps gate (tests/CI only, no runtime change).** `conformance-known-gaps.json` lists the
  cases the SDK does not implement yet (SQS `delay`, Kafka `backoff` tiers and `retry_republish`); each is
  actually run and reported as an honest `fail`, never written blindly. Only an assertion failure counts as a
  known gap; any other exception breaks the test. CI and release fail on a stale gap (listed but passing or
  skipped), an unlisted `fail`, or a gap reason without an `ADR-NNNN` / `.ssot/plans/` reference.
  The SQS / Artemis consume-side cases (`attempts_reconciliation`, `schema_version_gate`) are per-case `skip`s
  citing ADR-0010 / ADR-0018 (the PHP core ships producers only), not gaps.

### Changed
- `make()` (`urn`, `trace_id`) and `accepts()` (`trace_id`) trim only the closed ASCII set (space, `\t`,
  `\n`, `\v`, `\f`, `\r`); `trim()`'s default set (NUL, no `\f`) is no longer used (ADR-0032 section 5).
  The set is public as `EnvelopeCodec::BLANK_CHARS`.
- Decode: a non-string `job` is ignored with a warning and a valid string `urn` takes over; with neither,
  decode warns and returns `[]` (poison), like malformed JSON (ADR-0032 section 6).
- **Redis layout note (documentation, no behaviour change).** `RedisTransport`'s default layout is a plain
  `RPUSH <queue>`; it is NOT the Laravel-compatible `queues:<name>` + `:notify` layout of broker-bindings section 1.1.
  That layout is opt-in via the `$keyPrefix` constructor argument (`RedisTransport::LARAVEL_KEY_PREFIX`), and the
  conformance `redis_layout` cases now run through the real `publish()` instead of a re-implementation of the keys.
- The conformance runner enforces that every `skip` in `results.json` cites an ADR (ADR-0032).
- CI and release validate the conformance suite with a SHA-256-pinned `fetch.sh`.

## [1.23.0] - 2026-10-17

Implements ADR-0031 (extension keys + producer `meta`) against conformance v1.4.0. The envelope stays frozen
at `schema_version: 1`; nothing about the accepted wire shape widens except the `job` / `urn` resolution below.

### Added
- `EnvelopeCodec::make(..., array $meta = [])` — a producer write API for `meta` extension keys
  (`make($urn, $data, $queue, meta: ['ext' => ['acme' => 1]])`). The entries are merged after the core keys and
  travel through `encode` / `decode` / a re-emit unchanged (an empty object stays `{}`). A key that collides with a
  core key or a forbidden key throws `InvalidEnvelopeException` naming the JSON pointer.
- `EnvelopeCodec::CORE_META_KEYS` (`id`, `queue`, `lang`, `schema_version`, `created_at`).
- The behaviour-conformance runner understands the v1.4.0 sections and optional fields: `extension_write`,
  `encode_reject`, `forbidden_keys.expect_preserved`, `roundtrip.expect_absent_after_reencode`,
  `roundtrip.apply_dead_letter` + `expect_dead_letter` (via `DeadLetter::annotate`), and enforces "no decode warning"
  and `accepts()` on every roundtrip case. A unit test proves the runner reports a violation for a synthetic case.

### Changed
- **`EnvelopeCodec::encode()` rejects forbidden keys** (`timestamp`, the `urn` alias, `meta.max_retries`,
  `meta.attempts`, `meta.source`, `meta.ts`) with `InvalidEnvelopeException` instead of warning and stripping them.
  `decode()` is unchanged: it still warns and drops them. Code that relied on `encode()` silently stripping a
  forbidden key must stop setting it.
- `decode()` resolves the URN identity: a `job` that is empty or only ASCII whitespace (`" \t\n\v\f\r"`; not
  PHP's default `trim()` set) falls back to `urn`, the resolved value becomes `job` and `urn` is not kept. When
  `job` and `urn` are both present `job` wins, `urn` is dropped and a warning naming `/urn` is raised.
  `accepts()` accepts a blank `job` with a valid `urn`.
- Unknown top-level keys and `meta` entries holding an empty object keep `{}` through `decode` -> `encode`
  (previously `json_decode(..., true)` turned them into `[]`). The same holds for objects whose keys are
  `"0"`, `"1"`, … (`{"0":"a"}`): they now decode to `stdClass` instead of a PHP list, so a handler that read
  such a value with `[0]` must read it as an object. An empty object nested inside `data` is unchanged.

## [1.22.0] - 2026-10-12

### Added
- `Redrive\RewindingRedriveIO` — optional `RedriveIO` extension with `rewind(mixed $handle)` (the PHP mirror
  of Go's `Rewinder`). Whatever stops a `Redrive::run()` (the restore write back to the DLQ failed, the redrive
  write failed, the `select` predicate threw, the acknowledgement failed) the message that stopped it is
  never acked by the failure path and the IO is asked to hand back every reserved, unacknowledged message
  (Kafka: seek the consumer back, because an offset commit is cumulative and a later commit would otherwise
  skip the records of the rest of the batch). The handle passed to `rewind()` may already be acknowledged
  (restored after a failed redrive write) and must then not be redelivered. When several steps failed
  (publish, restore, rewind), `Redrive\RedriveRecoveryFailed` carries every error in one flat list
  (`getErrors()`); a lone error is thrown as is. A plain `RedriveIO` without `rewind` is unchanged, including
  the exception thrown when a redrive write and its restore both fail (the restore error, as before).
  No wire change.
- `Redrive\KafkaRedriveIO` (+ the `Redrive\KafkaRedriveClient` seam) — the concrete Kafka `RedriveIO`
  (`KeyedRedriveIO` + `RewindingRedriveIO`), behavior-identical to the Go/Java/.NET redrive: the record key
  is preserved (null stays null, `''` stays `''`; the constructor takes a `KeyedKafkaProducer`, so a keyless producer
  cannot silently drop it); a restore writes the original record back verbatim
  (payload, headers, key) with a fresh timestamp; an acknowledgement commits only the contiguous acked
  prefix of its partition; a failed restore rewinds every partition that still has unacknowledged records
  to its lowest unacknowledged offset. The client seam (poll / commit offset / seek) keeps the core free of
  `ext-rdkafka` (ADR-0019); the production binding to `RdKafka\KafkaConsumer` is the caller's, a reference
  one lives under `tests/Support/`. No wire change.
- CI: an opt-in `integration-live` job (Kafka `apache/kafka:3.9.0` service container + `setup-php`
  `extensions: rdkafka`) runs the `@group integration` live tests (`BQ_INTEGRATION=1`,
  `BQ_KAFKA_BROKERS`): a null / empty / non-empty key read back from the broker byte for byte across
  retry, DLQ and redrive, and the failed-restore rewind. The unit jobs run `--exclude-group integration`;
  the live tests also skip on their own when the env is not set.

### Changed

- Tests only: the vendored conformance suite is now 1.3.0 (exact-case envelope keys, last-wins duplicates: new `invalid-wrong-case-job`, `wrong-case-keys-roundtrip` and `duplicate-keys-last-wins` fixtures). No production change; the PHP core already behaved this way.

## [1.21.0] - 2026-10-11

### Added
- `Redrive\KeyedRedriveIO` — optional `RedriveIO` extension with `publishKeyed($queue, $body, ?string $key)`
  (the redrive-side mirror of `KeyedPublisher` / Go's `KeyedRepublisher`). `RedriveIO::pop()` may return an
  optional `key` entry.

### Fixed
- DLQ redrive now carries the Kafka record key (contract §6.5 "Record key on republish"): when the
  `RedriveIO` implements `KeyedRedriveIO`, the redrive write and every restore-to-DLQ write (dry-run, not
  selected, undecodable, publish failure) reuse the DLQ record's key byte-for-byte — null stays null, empty
  stays empty. A plain `RedriveIO` behaves exactly as before; the `bypass` header path carries no key.
  No wire change.

## [1.20.0] - 2026-10-11

MINOR: new public API (`KeyedKafkaProducer`, `KeyedPublisher`, `HasRecordKey`, `KafkaMessage` `$key`); the envelope is unchanged (`schema_version: 1`).

### Added
- `Transport\KeyedKafkaProducer` — optional `KafkaProducer` extension with `produceKeyed(..., ?string $key)`.
  An `ext-rdkafka` adapter implements it to carry a record key on the SDK-owned writes; a producer that
  does not keeps today's keyless behaviour.
- `Contracts\KeyedPublisher` (`publishKeyed()`, implemented by `KafkaTransport`) and `Contracts\HasRecordKey`
  (`recordKey()`, implemented by `KafkaMessage`).
- `KafkaMessage` gained a trailing `?string $key = null` constructor argument; `KafkaConsumerClient` /
  `KafkaRetryConsumerClient::receive()` may return an optional `key` entry.

### Fixed
- The original Kafka record key is now preserved (null stays null, empty stays empty, never synthesised)
  on the retry-topic republish, the retry-to-work re-inject, the envelope DLQ and the raw (poison /
  version-gate-rejected) DLQ, which previously dropped it. Partition equality is not guaranteed.
  Requires a `KeyedKafkaProducer` producer; with a plain `KafkaProducer` the key is still dropped.

## [1.19.0] - 2026-10-10

MINOR: new public API (`KafkaConsumer::UNSUPPORTED_SCHEMA_URN_PREFIX`, `KafkaMessage` `$routedUrn`)
alongside the fix below. The envelope stays at `schema_version: 1`.

### Added
- `KafkaConsumer::UNSUPPORTED_SCHEMA_URN_PREFIX` (`babelqueue:unsupported-schema-version:`), the reserved routing URN
  prefix of a record rejected by the schema-version gate (same shape as `PulsarConsumer`).
- `KafkaMessage` takes an optional trailing `$routedUrn` constructor argument (the URN the `Dispatcher` routes on;
  same shape as `PulsarMessage`). Additive; existing callers are unaffected.

### Fixed
- **`KafkaConsumer` now applies the `bq-schema-version` gate (broker-bindings §6.3 / §6.7).** The header was
  never read, so a record carrying an unsupported version was decoded and routed. The header is now read
  **before** the body is decoded: missing or blank (empty / ASCII whitespace only; not `trim()`) takes the
  normal path, any other value that is not exactly `"1"` is rejected without decoding. A rejected record is
  delivered as a `KafkaMessage` routed on `babelqueue:unsupported-schema-version:<value>`, mirroring
  `PulsarConsumer`: the `Dispatcher` takes its unknown-URN path, never a handler, and the dead-letter copy keeps
  the original bytes.
- The Kafka and Pulsar conformance tests now run the vendored `schema_version_gate` tables.

## [1.18.0] - 2026-10-10

MINOR: new public API (`PulsarConsumer` `$onRoutingMismatch` hook) alongside the fixes below. The envelope stays at
`schema_version: 1`. Operators using the Kafka retry tiers: see the Migration section below.

### Added
- `PulsarConsumer` takes an optional `$onRoutingMismatch` callable (`fn(string $propertyUrn, string $bodyUrn, array $envelope)`),
  called when the `bq-job` property and the body URN differ. It is a separate diagnostic hook (default: none);
  an exception it throws is swallowed and never changes the acknowledge / redeliver flow. It runs after the
  `attempts` reconcile (the envelope it receives carries the reconciled value). PHP has no `accepts()` gate
  in the consumer, so unlike the other SDKs the hook is not skipped for a non-conformant envelope.
- `PulsarMessage` takes an optional trailing `$routedUrn` constructor argument (the URN the `Dispatcher`
  routes on; see the `bq-job` routing fix below).

### Fixed
- `PulsarConsumer` now version-gates on `bq-schema-version` (broker-bindings §5.7 step 3). The property is read
  before the body is decoded. A missing or blank value changes nothing; "Blank" is the same set in every SDK: the empty string or only ASCII whitespace (space, `\t`, `\n`, `\v`, `\f`, `\r`); anything else (NBSP, U+001C-U+001F, U+0085, U+FEFF, U+3000, ...) is not blank and is rejected unless it is exactly the supported version. (`trim()` is not used: its default set contains `\0` and lacks `\f`.) Any other value than
  `EnvelopeCodec::SCHEMA_VERSION` (`"2"`, `"x"`, `"01"`, ... exact string match) leaves the body undecoded and
  returns a `PulsarMessage` whose routing URN is the reserved `PulsarConsumer::UNSUPPORTED_SCHEMA_URN_PREFIX . <value>`.
  No handler owns it, so the `Dispatcher` takes its existing unknown-URN path (`on_unknown_urn`), and the error
  names the rejected version. The message's envelope is `['raw' => <body>, 'attempts' => n]`, so a dead-letter
  copy keeps the producer's bytes. The routing-mismatch hook is not called for a gated message. Also corrected the
  `PulsarConsumer` docblock: the `Dispatcher` does not validate the envelope (there is no `accepts()` gate here).
  The sentinel is an in-process marker only: the `Dispatcher` / `DeadLetterPublisher` write the record from the
  raw body and never put the reserved URN on the wire, and a released (negatively acknowledged) message is
  redelivered by the broker unchanged, so a redrive meets the same gate. Note: because the gate does not decode
  the body, `meta.queue` is unknown, so a gated message's dead-letter record goes to `default.dlq` (the
  `DeadLetterPublisher` fallback) instead of `<queue>.dlq`; watch `default.dlq` for these.
- `PulsarConsumer` now follows broker-bindings §5.2/§5.7. `PulsarMessage::getUrn()` (what the
  `Dispatcher` routes on) is the `bq-job` message property, falling back to the body's URN when the
  property is absent or blank; `attempts` is the authoritative `bq-attempts` property (valid only as
  `^[0-9]+$` within int32), falling back to the body when it is absent or invalid, then floored with
  the 0-based `redeliveryCount`. Previously it routed on the body URN and ignored `bq-attempts`. The
  envelope handed to handlers is still the decoded body, and a body without a `job` is never routed.
  The envelope is unchanged (`schema_version: 1`).
- `KafkaRetryRouter` now publishes retry records to `<workTopic>.retry.<n>`, where
  `n` is the 1-based tier index in ascending-delay order (`orders.retry.1`,
  `orders.retry.2`, ...), as broker-bindings.md §6.4/§6.5 specify and as the
  Java/.NET/Node SDKs already do. Previously it used the delay in ms
  (`orders.retry.5000`). The `bq-delay` header (tier delay in ms) is unchanged.
- `KafkaRetryRouter` sorts `delayTiersMs` ascending on construction, so
  `<workTopic>.retry.<n>` always maps to the n-th smallest delay (as in the
  Java/.NET/Node SDKs), regardless of the order the tiers were passed in.

### Migration
This changes the retry topic names, so it is a behaviour change for operators.
Roll it out in this order so neither the old nor the new topics are left unread:
1. Create the new `<workTopic>.retry.1` ... `<workTopic>.retry.N` topics (one per
   delay tier, ascending).
2. Subscribe the `KafkaRetryConsumer` to both the old `<workTopic>.retry.<delayMs>`
   topics and the new ones.
3. Upgrade the router (producers of retry records).
4. Once the old `.retry.<delayMs>` topics are drained, unsubscribe the consumer
   from them and delete them.

## [1.17.0] - 2026-10-03

MINOR: new public API (warning sinks, `HasRawBody`, the `FORBIDDEN_*`
constants) alongside the fixes below. The envelope stays at
`schema_version: 1`.

### Added
- `EnvelopeCodec::decode()` takes an optional `?callable $onWarning` sink
  (`fn (string $message, string $pointer)`), and
  `EnvelopeCodec::setWarningHandler(?callable)` sets the process-wide sink used
  when no per-call sink is given (`null` restores the `error_log()` fallback).
- The `EnvelopeCodec::FORBIDDEN_*` constants listing the message-envelope.md §10
  keys.
- `BabelQueue\Contracts\HasRawBody` — a consumed message that can return the
  exact body it was decoded from. `KafkaMessage` and `PulsarMessage` implement it
  (`rawBody()`); `KafkaConsumer` and `PulsarConsumer` fill it. The new constructor
  argument is optional and last, so existing callers are unaffected.

### Fixed
- **Empty `data` encodes as `{}`, never `[]` (R0-C7).** PHP cannot tell an empty
  associative array from an empty list, so `EnvelopeCodec::encode()` wrote an empty
  payload as `"data":[]`. It now writes `"data":{}` (message-envelope.md §3, GR-3);
  a non-empty associative `data` encodes exactly as before. Decoding `{"data":{}}`
  and re-encoding it keeps `{}`. A `data` array PHP holds as a list (such as a
  decoded `{"0":"a","1":"b"}`) is likewise written as an object, so a decode →
  re-encode (retry, DLQ) keeps the object shape instead of emitting a JSON array.
- **List `data` is rejected on decode.** `EnvelopeCodec::decode()` now treats an
  envelope whose `data` is a non-empty JSON array as poison (returns `[]`, like
  malformed JSON) and reports a warning naming `/data`. The verdict is taken from
  the raw JSON shape, so an object with index-like keys (`{"0":"a","1":"b"}`) is
  accepted, as in 1.16.0 and the other SDKs. An empty `"data":[]` is still
  accepted (read as `{}`), because 1.16.0 and earlier encoded an empty payload that
  way. `accepts()` and `EnvelopeValidator` work on an already-decoded array, which
  cannot tell `[1,2]` from `{"0":1,"1":2}`; they keep requiring an array `data`.
- **A poison message keeps its body in the DLQ.** `DeadLetterPublisher` used to
  dead-letter the empty envelope of an undecodable message. For a message that
  carries its raw body (`HasRawBody`) it now writes the original JSON object (or
  `{"raw": "<body>"}` for malformed JSON) plus the `dead_letter` block — the shape
  the Laravel adapter already writes (error-handling.md §6/§7).
  That copy is serialised as-is rather than through `encode()`, so a rejected list
  `data` stays a JSON array in the DLQ.
- **Kafka retry re-injection keeps an undecodable record intact.**
  `KafkaRetryConsumer` re-injects such a record verbatim (its `bq-` headers minus
  `bq-delay` / `bq-original-topic`) instead of re-encoding the empty envelope.
- **Produce-side transports no longer log a misleading warning.** The AMQP, Kafka,
  Pulsar, STOMP and SQS transports decode a payload only to project its headers and
  publish it verbatim, so they now decode with a silent sink instead of reporting a
  forbidden key as "dropped".

### Changed
- **Forbidden envelope keys are dropped with a warning (K-15).** The §10 keys
  (`timestamp`, `meta.max_retries`, `meta.attempts`, `meta.source`, `meta.ts`) are
  tolerated on decode but removed, each reported through a warning that names its
  JSON pointer (e.g. `/meta/ts`); `encode()` never emits them. The warning says
  what happened: "it was not emitted" on encode, "it was dropped from the decoded
  envelope" on decode. Warnings go to the per-call `$onWarning` sink, else the
  `setWarningHandler()` sink, else `error_log()`.

### Tests
- `BehaviourConformanceTest` runs the vendored conformance `roundtrip`,
  `data_shape`, `forbidden_keys` and `payload_schema_unicode` sections.
- New coverage for the DLQ raw-body path, verbatim Kafka re-injection, silent
  transports, the warning wording and the `error_log()` fallback.
- A PHPUnit extension (`tests/Support/ResetWarningHandlerExtension.php`) resets the
  global warning sink after every test, so the suite is not order-dependent.

### CI
- **Release workflow: Packagist credentials moved out of the URL.** The optional
  "Notify Packagist" step now sends `Authorization: Bearer USERNAME:API_TOKEN`
  (Packagist's documented scheme) to `https://packagist.org/api/update-package`
  instead of passing `username` / `apiToken` as query parameters, so the token can
  no longer surface in request logs, proxies or curl error output. Secret names are
  unchanged (`PACKAGIST_USERNAME`, `PACKAGIST_TOKEN`).
- Added `.github/dependabot.yml` (weekly `composer` and `github-actions` updates).

## [1.16.0] - 2026-06-21

### Added
- **Runtime GDPR field encryption (ADR-0030).** Opt-in, standalone helpers that encrypt the `data`
  fields a registry declared `x-gdpr-sensitive` before publish and decrypt them after decode —
  matching the Go reference. The envelope stays **frozen** (GR-1): only a sensitive leaf's *value*
  changes, becoming a ciphertext **string**, so `data` stays pure JSON (GR-3), `schema_version`
  stays **1**, and `trace_id` is untouched (GR-4). An SDK without the key still carries the
  envelope (it just can't read the protected fields).
  - `BabelQueue\Gdpr\Cipher` — the caller-provided encryption seam (`encrypt()` / `decrypt()`),
    bound to a KMS / Vault / HSM / tokenisation service. Keeping it an interface holds GR-7: the
    core pulls **no** crypto dependency — it stays `ext-json`.
  - `BabelQueue\Gdpr\OpenSslCipher` — a reference AES-256-GCM cipher (random IV + 128-bit auth tag,
    base64) on **`ext-openssl`**, an **optional** path (a Composer `suggest`, not a `require`). A
    32/24/16-byte key selects AES-256/192/128-GCM; a wrong key or tampered ciphertext fails GCM
    authentication and throws.
  - `BabelQueue\Gdpr\Gdpr::protect()` / `unprotect()` — rewrite each marked leaf **in place**,
    canonical-JSON-encoding the value then replacing it with the ciphertext string (and the exact
    inverse), restoring values **byte-for-byte**. Supports nested objects (`profile.full_name`),
    array items (`addresses[].line`), scalar array items, and a root mark. An absent marked field
    is skipped; a non-string leaf on `unprotect()` is left untouched (idempotent on cleartext); a
    wrong key throws the typed `BabelQueue\Gdpr\DecryptException` so the message takes retry / DLQ.
  - `BabelQueue\Schema\SensitivePaths` / `SensitivePath` — parse the `x-gdpr-sensitive` keyword
    (boolean `true` or a non-empty category string) from a decoded `data` schema and expose the
    sensitive paths, mirroring the Go `schema.SensitivePaths()`. Parsing is **validation-neutral**
    — annotating a schema is never a breaking change. Strictly opt-in; schema validation still runs
    on **cleartext** (validate before `protect()` / after `unprotect()`).

## [1.15.0] - 2026-06-21

### Added
- **Persistent idempotency stores (ADR-0022).** Two production-grade backends now implement the
  frozen `BabelQueue\Idempotency\IdempotencyStore` so a fleet of consumers shares one dedupe record,
  plus a new opt-in `BabelQueue\Idempotency\ClaimingStore` extension (`claim()` / `release()`) that
  adds the **atomic in-flight claim** the single-process `InMemoryStore` cannot:
  - `BabelQueue\Idempotency\PdoStore` — Postgres / MySQL / SQLite over **PDO** (a PHP extension, so
    nothing is added to `require` — GR-7 intact). The atomic claim is a portable **unique-key
    `INSERT` caught as a duplicate** (every engine enforces the `message_id` PRIMARY KEY atomically —
    no `ON CONFLICT` / `INSERT IGNORE` dialect branch needed); an expired claim is re-acquired by one
    conditional `UPDATE … WHERE state='claimed' AND expires_at < now`. Ship the table with
    `PdoStore::ddl()`; the table name is injectable and identifier-validated.
  - `BabelQueue\Idempotency\RedisStore` — atomic claim via `SET key value NX PX <ttl_ms>` (the same
    idiom Go/Python use), riding the same optional `predis/predis` client as `RedisTransport`. A
    commit drops the TTL (a committed id is permanent); `release()` is a Lua compare-and-delete so it
    never clobbers a commit.
  - `BabelQueue\Idempotency\ClaimingDispatch::wrap()` drives the claim/commit/release lifecycle: a
    claim won runs + commits, a committed duplicate skips, a delivery that loses to an in-flight peer
    throws `ClaimParkedException` so it is **parked** (redelivered, not acked), and a thrown handler
    releases the claim for prompt retry. TTL bounds a crash between claim and commit (still
    at-least-once, never exactly-once). `Idempotent::wrap` still drives any `IdempotencyStore`
    unchanged. The frozen base interface is untouched; `schema_version` stays **1**.
- **Replay-bypass guard — PHP parity (ADR-0027).** A deliberate DLQ replay can now tell its handler
  to skip external side-effects that already fired (don't re-charge, don't re-email), while the
  idempotent core still runs — matching the Go reference. It rides the out-of-band transport-header
  seam (`HeaderPublisher` / `HasHeaders` / `Support\Headers`) shipped for OTel (ADR-0028); the marker
  rides **beside** the frozen envelope, never in it (GR-1):
  - `BabelQueue\Redrive\ReplayBypass` — the consume-side guard: `HEADER` (`bq-replay-bypass`,
    identical to Go's `HeaderReplayBypass`, so a Go-produced replay is recognised by a PHP consumer),
    `isReplay(HasHeaders)`, `bypassExternalEffects(HasHeaders, fn)` and a `wrap()` decorator — the
    PHP mirror of Go's `IsReplay` / `BypassExternalEffects`.
  - `BabelQueue\Redrive\HeaderRedriveIO` — an optional `RedriveIO` capability (`publishWithHeaders`)
    so the publish-only redrive seam can carry the marker (the analogue of Go's `HeaderPublisher`
    check).
  - `RedriveOptions::$bypass` + `RedriveItem::$bypassed` — `Redrive::run()` with `bypass: true` over
    a `HeaderRedriveIO` stamps the marker on each redriven message and sets `bypassed`; over a plain
    `RedriveIO` it is a best-effort no-op (`bypassed` stays false). `schema_version` stays **1**;
    `trace_id` preserved (GR-4).

## [1.14.0] - 2026-06-21

### Added
- **OpenTelemetry v0.2 — W3C `traceparent` transport-header propagation (ADR-0028, implements
  ADR-0025 Option 2).** `BabelQueue\Otel\Tracing` now layers **true cross-hop span parent-child
  linkage** on top of the v0.1 `trace_id` correlation: on **produce** it injects the active span
  context as a W3C `traceparent` (and `tracestate`) onto the outgoing **transport headers** — beside
  the frozen envelope, never in it (GR-1) — via the new optional `BabelQueue\Contracts\HeaderPublisher`
  capability; on **consume** `Tracing::wrap()` reads a delivered message's headers (when it implements
  the new `BabelQueue\Contracts\HasHeaders` seam) and starts the `process <urn>` CONSUMER span as a
  true **child** of the producer span. **With no `traceparent` it falls back to the v0.1
  `trace_id`-derived parent** — a strict, backward-compatible upgrade (no regression). The W3C
  inject/extract uses OTel's own `TraceContextPropagator`, which lives in `open-telemetry/api` — still
  a `suggest`, so the core stays `ext-json` (GR-7); `trace_id` is preserved end-to-end (GR-4) and
  `schema_version` stays **1**.
- **Out-of-band transport-header seam (dependency-free core):** `BabelQueue\Contracts\HeaderPublisher`
  (optional `Transport` capability — `publishWithHeaders()`), `BabelQueue\Contracts\HasHeaders`
  (consume-side — surface a delivered message's headers), and the pure `BabelQueue\Support\Headers`
  helper (`sanitize()` / `merge()`, the shared merge-not-clobber idiom). This is the same out-of-band
  seam the replay-bypass marker uses (ADR-0027); `traceparent` is the second rider.
- **Reference transports now carry `traceparent`:**
  - `RedisTransport` implements `HeaderPublisher` via a transport-owned `__bq_frame` JSON frame that
    wraps the bare wire envelope (Redis has no native per-message metadata channel — the LREM ack
    handle *is* the stored value). Opt-in and backward compatible: a plain `publish()` (and
    `publishWithHeaders()` with no usable headers) stores the **bare** envelope byte-for-byte; the new
    `RedisTransport::unframe()` detects frame-vs-bare by the reserved `__bq_frame` sentinel (a frozen
    envelope never has it), so bare/cross-version queue values consume exactly as before.
  - `AmqpTransport` implements `HeaderPublisher`, merging the header into the AMQP message headers
    beside the contract `x-*` headers (contract wins a key collision).
  - `SqsTransport` implements `HeaderPublisher`, merging the header into the SQS `MessageAttributes`
    beside the contract `bq-*` attributes (contract wins; bounded by the 10-attribute SQS cap).
  - `KafkaMessage` now implements `HasHeaders` (surfacing its `bq-*` record headers), the consume-side
    hook a future Kafka producer-side `traceparent` would reach. Kafka/Pulsar/STOMP **producer-side**
    wiring is a documented follow-up; until then they degrade to v0.1 `trace_id` correlation (no error).

  A plain `publish()` stays byte-identical on every transport. Purely additive (the envelope is
  unchanged, `schema_version: 1`); ships as a MINOR.

## [1.9.0] - 2026-06-14

### Added
- **Apache Kafka retry-topic machinery (§6.4/§6.5)** — `BabelQueue\Transport\KafkaRetryRouter` and
  `BabelQueue\Transport\KafkaRetryConsumer`, the SDK-owned **retry / DLQ** pattern Kafka can't give
  natively (no delayed delivery, no retry queue, no dead-letter queue), completing reliable Kafka
  consume for PHP. On a work-topic handler **failure**, `KafkaRetryRouter::route($message, $e)`
  republishes the envelope to the next **tiered delay topic** `<workTopic>.retry.<delayMs>` (default
  tiers **5s / 30s / 5m / 30m**) with `bq-attempts` incremented (and the body's top-level `attempts`
  kept in sync), stamping the `bq-delay` (tier ms) and `bq-original-topic` (work topic) re-injection
  headers; once attempts are exhausted (`next >= maxAttempts`) it dead-letters to `<workTopic>.dlq`
  with the additive `dead_letter` block (`DeadLetter::annotate`, ADR-0009) instead. The caller then
  returns so the original record commits (process-then-commit, §6). A separate process runs
  `KafkaRetryConsumer::consume()` over the retry topics: it reads each `<workTopic>.retry.<delayMs>`
  record, **waits the tier delay cooperatively** (there is no broker timer — it heartbeats the
  consumer via a keep-alive `poll(0)` so a wait longer than `max.poll.interval.ms` does not evict it
  from its group, rather than one blocking sleep), then **re-injects** the record into its
  `bq-original-topic` and commits. Attempts are **not** re-incremented on re-injection (the
  work-topic handler counts the attempt). `bq-trace-id` is preserved byte-for-byte across every
  retry hop (GR-4). The re-injection consumer takes a new one-method
  `BabelQueue\Transport\KafkaRetryConsumerClient` seam (`receive()` / `poll()` keep-alive /
  `commit()`) — a separate seam from `KafkaConsumerClient` so its existing adapter is untouched — and
  the wait is driven by injectable `$now`/`$sleep` seams, so both classes stay dependency-free behind
  the seams and unit-test against fakes with no real time. `KafkaMessage` now additively surfaces the
  raw `bq-` record headers (`header()` / `headers()`) so the router can route a retry record back to
  its work topic across hops. This makes the `Consume\Dispatcher` `maxAttempts` dead-letter cap
  **effective on Kafka** (since `bq-attempts` now grows across retry hops, not just on Pulsar's native
  redelivery count). Proven live with a **retry → re-inject → success** cycle and a
  **poison → exhaust → DLQ** path over a real Redpanda via `ext-rdkafka`. The envelope is unchanged
  (`schema_version: 1`); purely additive. Ships as a MINOR.

## [1.8.0] - 2026-06-14

### Added
- **Framework-less consume runtime** — `BabelQueue\Consume\Dispatcher` and
  `BabelQueue\Consume\DeadLetterPublisher`, the missing glue that makes the core consumers
  (`PulsarConsumer`, `KafkaConsumer`) usefully runnable without a framework. The `Dispatcher` is a
  **URN → handler registry** that is itself **callable**, so it plugs straight into a consumer's
  loop: `$consumer->consume($dispatcher, $shouldStop)`. It routes each decoded message to its
  handler, applies the four `on_unknown_urn` strategies (`fail`/`delete`/`release`/`dead_letter`,
  via the existing `Routing\UnknownUrnStrategy`), and — with `maxAttempts` + a publisher — caps a
  poison message by **dead-lettering** it instead of redelivering forever, all through the consume
  loop's ack-on-return / redeliver-on-throw contract. `DeadLetterPublisher` enriches the envelope
  with the additive `dead_letter` block (`DeadLetter::annotate`, ADR-0009) and publishes it to
  `<queue>.dlq` via any `Transport`. A new `Contracts\ConsumedMessage` (the read-only view +
  `attempts()` + `envelope()`), now implemented by `PulsarMessage`/`KafkaMessage`, is the runtime's
  input. This brings PHP framework-less consume to parity with the Python/Node runtimes' dispatch +
  unknown-URN + DLQ. (The Kafka **retry-topic** delay/backoff tier — §6.4/§6.5 — is a follow-up; the
  `maxAttempts` cap is effective on Pulsar today and on Kafka once retry topics are configured.) The
  envelope is unchanged (`schema_version: 1`); purely additive. Ships as a MINOR.

## [1.7.0] - 2026-06-14

### Added
- **Offline JSON Schema validator** — `BabelQueue\Validation\SchemaValidator`, a dependency-free,
  producer-side structural validator that checks a decoded envelope against the **bundled** canonical
  JSON Schema (`src/Validation/message-envelope.schema.json`), so an app can validate an envelope at
  runtime with **no network access and no JSON-Schema library**. It is the strict counterpart to the
  lenient consumer-side `EnvelopeValidator`: it requires `job` (no `urn` alias), the full `meta`
  block, UUID-shaped ids, the `lang` enum and the `schema_version` const, plus the optional
  `dead_letter` block, returning `"<path>: <reason>"` violations. The bundled schema is byte-identical
  to the canonical contract/conformance schema (a drift-guard test enforces it). The envelope is
  unchanged (`schema_version: 1`); purely additive. Ships as a MINOR.

### Internal
- **CI:** `release.yml` now runs the **≥90% coverage gate** (mirroring `ci.yml`), so a sub-threshold
  tag can no longer publish.

## [1.6.0] - 2026-06-14

### Added
- **Apache Kafka consumer** — `BabelQueue\Transport\KafkaConsumer`, the framework-less **consume**
  half for §6 over `ext-rdkafka` (the counterpart to `KafkaTransport`;
  [§6](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-kafka), ADR-0019). Consume is
  **process-then-commit** (at-least-once): the `consume(callable $handler, ?callable $shouldStop)`
  loop polls a record, runs the handler, and **commits the offset only on success** — a thrown
  handler leaves the record uncommitted (re-delivered on the next restart/rebalance). Per §6 the
  **`attempts` counter is the `bq-attempts` record header (authoritative — Kafka has no native
  delivery count), falling back to the body's `attempts`** when the header is absent; note this is
  *not* a `max` (the header overrides even when lower), unlike §5 Pulsar. The reconciled value is
  exposed via `KafkaMessage::attempts()` so a handler can implement its own retry-topic / DLQ
  policy. Also exposes the `receive()` / `commit()` primitives. `KafkaMessage` is the read-only
  `InboundMessage` view. Decoupled from `ext-rdkafka` behind a one-method
  `BabelQueue\Transport\KafkaConsumerClient` seam — dependency-free and unit-testable with a fake
  (the **GR-7 relaxation is the C extension, opt-in, ADR-0019**, same as the producer). URN dispatch
  / `on_unknown_urn` / the §6 retry-topic machinery stay the caller's concern, keeping the core
  minimal. Proven live with a **Java → PHP(ext-rdkafka)** round-trip over a real Redpanda. The
  envelope is unchanged (`schema_version: 1`). Ships as a MINOR.

## [1.5.0] - 2026-06-14

### Added
- **Apache Pulsar consumer** — `BabelQueue\Transport\PulsarConsumer`, the framework-less **consume**
  half for §5 over Pulsar's native **WebSocket consumer API** (the counterpart to `PulsarTransport`;
  [§5.5](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-pulsar), ADR-0020). It is the
  first consume surface on the otherwise publish-only core. It exposes the §5.5 primitives —
  `receive()` (decode + reconcile attempts), `acknowledge()` (delete) and `release()`
  (`negativeAcknowledge` → redelivery, at-least-once) — plus a `consume(callable $handler, ?callable
  $shouldStop)` loop that acks on success and releases when the handler throws. Per §5.5 it
  **reconciles `attempts = max(body.attempts, redeliveryCount)`** (Pulsar's redelivery count is
  0-based, so no `-1`), exposed via `PulsarMessage::attempts()` so a handler owns its retry /
  dead-letter policy on a poison message. `PulsarMessage` is the read-only `InboundMessage` view
  (URN/trace/data/meta) plus the ack handle. Decoupled from the WebSocket library behind a
  one-method `BabelQueue\Transport\PulsarWebSocketConsumerClient` seam — dependency-free and
  unit-testable with a fake; **GR-7 stays intact** (pure-PHP WebSocket, no C extension, like the
  producer). URN dispatch / `on_unknown_urn` / DLQ stay the caller's concern (a framework adapter or
  runner), keeping the core minimal. Proven live with a **Java(native) → PHP(WebSocket)** round-trip
  over a real Pulsar standalone. `textalk/websocket` is a Composer **suggest**. The envelope is
  unchanged (`schema_version: 1`). Ships as a MINOR.

## [1.4.0] - 2026-06-14

### Added
- **Apache Pulsar transport** — `BabelQueue\Transport\PulsarTransport`, a framework-less Pulsar
  producer over Pulsar's native **WebSocket API** ([§5 of the broker-bindings
  contract](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-pulsar), ADR-0020). The
  message **value** is the canonical envelope; the contract fields are mirrored onto `bq-` native
  **message properties** (string→string, integers stringified —
  `bq-job`/`bq-trace-id`/`bq-message-id`/`bq-schema-version`/`bq-source-lang`/`bq-attempts`; note
  **hyphens**, as on Kafka/SQS, unlike the §7 Artemis `bq_` underscores). The BabelQueue queue maps
  to `persistent://<tenant>/<namespace>/<queue>`; the native `publishTimestamp` is broker-set and
  informational, so the body's `meta.created_at` stays authoritative (the adapter must not set the
  frame's `eventTime`). **Unlike the §6 Kafka path (ADR-0019), GR-7 stays intact**: Pulsar's
  WebSocket service is driven by a **pure-PHP** client (e.g. `textalk/websocket`) — no C extension —
  so this is opt-in like the §7 Artemis STOMP path. Decoupled from the WebSocket library behind a
  one-method `BabelQueue\Transport\PulsarWebSocketClient` seam — dependency-free and unit-testable
  with a fake (the adapter derives the `ws://…/ws/v2/producer/…` endpoint, base64-encodes the
  payload, attaches the properties, and checks the producer ack). `textalk/websocket` is a Composer
  **suggest**. Proven live with a PHP(WebSocket)→native-client round-trip over a real Pulsar
  standalone (the §5 `bq-` properties and the envelope body read back byte-identical). A producer
  transport (PHP consumes Pulsar via a framework worker — a consumer is a follow-up). The envelope
  is unchanged (`schema_version: 1`). Ships as a MINOR.

## [1.3.0] - 2026-06-14

### Added
- **Apache Kafka transport** — `BabelQueue\Transport\KafkaTransport`, a framework-less Kafka
  producer ([§6 of the broker-bindings
  contract](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-kafka), ADR-0019). The
  record **value** is the canonical envelope, the record **timestamp** mirrors `meta.created_at`
  (Unix ms), and the contract fields are mirrored onto `bq-` **record headers** (UTF-8 strings —
  `bq-job`/`bq-trace-id`/`bq-message-id`/`bq-schema-version`/`bq-source-lang`/`bq-attempts`; note
  **hyphens**, unlike the §7 Artemis `bq_` underscores). Decoupled from `ext-rdkafka` behind a
  one-method `BabelQueue\Transport\KafkaProducer` seam — dependency-free and unit-testable with a
  fake (wrap a real `RdKafka\Producer` in a one-line adapter calling `producev()`). **`ext-rdkafka`
  is a Composer `suggest`, never a `require`: it is a C extension over `librdkafka`, so this is an
  opt-in transport that deliberately relaxes the zero-heavy-dependencies rule for Kafka only
  (ADR-0019) — every Kafka-free app keeps the pure-userland install.** A producer transport (PHP
  consumes Kafka via a framework worker — a consumer is a follow-up). The envelope is unchanged
  (`schema_version: 1`). Ships as a MINOR.

## [1.2.0] - 2026-06-14

### Added
- **Apache ActiveMQ Artemis transport (STOMP)** — `BabelQueue\Transport\StompTransport`, a
  framework-less Artemis producer over **STOMP** ([§7 of the broker-bindings
  contract](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-activemq-artemis),
  ADR-0018). PHP has no mature native AMQP-1.0 client, so it reaches Artemis over STOMP (the
  pure-PHP `stomp-php`); Artemis bridges STOMP↔AMQP-1.0↔JMS on the same address, so a message it
  produces is consumed natively by the Java/.NET/Node/Python/Go Artemis SDKs. The envelope is the
  frame body; the §7 fields map onto STOMP headers (`correlation-id` = `trace_id`, `content-type`,
  and the string `bq_schema_version`/`bq_source_lang`/`bq_attempts`/`bq_app_id`). Routing is
  **body-authoritative** (a STOMP header cannot set the `x-opt-jms-type` annotation, so consumers
  route on the body's `job` URN). Decoupled from `stomp-php` behind a one-method
  `BabelQueue\Transport\StompClient` seam — dependency-free and unit-testable with a fake (wrap a
  real `Stomp\StatefulStomp` in a one-line adapter). `stomp-php/stomp-php` is a Composer
  **suggest**. Proven live with a PHP(STOMP)→Python(AMQP 1.0) round-trip over a real Artemis. The
  envelope is unchanged (`schema_version: 1`); a producer transport (PHP consumes Artemis via a
  framework worker — a Laravel STOMP driver is a follow-up). Ships as a MINOR.

## [1.1.0] - 2026-06-12

### Added
- **Amazon SQS transport** — `BabelQueue\Transport\SqsTransport`, a framework-less SQS
  producer implementing [§3 of the broker-bindings contract](https://babelqueue.com): it
  sends the canonical envelope as the `MessageBody` and projects the envelope onto native
  SQS `MessageAttributes` (`bq-job`/`bq-trace-id`/`bq-message-id`/`bq-schema-version`/
  `bq-source-lang`/`bq-created-at`; FIFO `MessageGroupId`/`MessageDeduplicationId`). It is
  decoupled from `aws/aws-sdk-php` behind a one-method `BabelQueue\Transport\SqsClient`
  seam, so it is dependency-free and unit-testable with a fake (wrap a real
  `Aws\Sqs\SqsClient` in a one-line adapter — see the class docs). The envelope is
  unchanged (`schema_version: 1`); SQS is purely additive.

## [1.0.0] - 2026-06-07

**1.0.0 — the public API is now SemVer-stable**: breaking changes require a MAJOR,
following the deprecation policy (deprecate → remove across a MINOR window). The
wire envelope is unchanged and remains `schema_version: 1`. Full reference + the
contract live at [babelqueue.com](https://babelqueue.com).

### Added
- `EnvelopeCodec::make(string $urn, array $data, string $queue = 'default', ?string $traceId = null)`
  — the data-first envelope builder shared by every other SDK (`make`/`Make`).
  `fromJob()` now delegates to it (byte-identical output). Closes the cross-SDK
  producer-API parity gap (see [API review](https://babelqueue.com)).

### Changed
- `EnvelopeCodec::urn()` returns `''` for a non-string `job`/`urn` instead of
  coercing it; a non-string URN is then rejected by `accepts()` /
  `EnvelopeValidator` (URNs must be strings — GR-2).

### Internal
- CI runs **PHPStan (level 9)** over `src` and enforces a **>=90% line-coverage
  gate** (`bin/check-coverage.php`). Locally: `composer analyse`,
  `composer test:coverage`, `composer coverage:check`.
- **GR-8 latency benchmark** (`OverheadBenchmarkTest`) — asserts the envelope
  encode/decode path adds **≤2%** over plain-JSON serialization vs a conservative
  750µs broker round-trip.

## [0.3.0] - 2026-06-06

### Added
- `Validation\EnvelopeValidator` — consumer-side validation *with a reason*
  (`check()`/`isValid()`/`validate()`). `isUnsupportedSchemaVersion()` and the
  `REASON_UNSUPPORTED_SCHEMA_VERSION` reason let a consumer **quarantine** a
  message from a newer producer instead of silently dropping it.
  `Exceptions\InvalidEnvelopeException` carries the reason and the offending
  envelope.
- Framework-less reference transports implementing `Contracts\Transport` for use
  without Laravel/Symfony: `Transport\RedisTransport` (`RPUSH` onto the shared
  list, interoperable with every SDK's reliable-queue consumer) and
  `Transport\AmqpTransport` (durable queue, persistent message, contract AMQP
  properties: `type`=URN, `correlation_id`=`trace_id`, `message_id`=`meta.id`,
  `x-schema-version`/`x-source-lang`/`x-attempts`). Their broker clients
  (`predis/predis`, `php-amqplib/php-amqplib`) are **optional** — declared under
  `suggest`, not `require`, so the core stays dependency-free.

## [0.2.0] - 2026-06-06

### Added
- `EnvelopeCodec::urn()` — resolve the message URN (`job`, accepting `urn` as an
  inbound alias).
- `EnvelopeCodec::accepts()` — consumer-side envelope validation (rejects an empty
  URN, an unsupported `meta.schema_version`, a blank `trace_id`, non-object `data`
  or non-integer `attempts`).
- Shared **cross-SDK conformance suite** under `tests/conformance/` (vendored from
  the canonical `conformance/` set) plus a `ConformanceTest` runner.

## [0.1.0] - 2026-06-06

### Added
- `Codec\EnvelopeCodec` — builds, encodes and decodes the canonical
  `{job, trace_id, data, meta, attempts}` envelope (`SCHEMA_VERSION`, `SOURCE_LANG`).
  The single PHP implementation of the wire format.
- Contracts: `PolyglotJob`, `HasBabelUrn`, `HasTraceId`, `InboundMessage`, `Transport`.
- `DeadLetter\DeadLetter::annotate()` — additive `dead_letter` block builder.
- `Routing\UnknownUrnStrategy` — `fail` / `delete` / `release` / `dead_letter` constants.
- `Support\Uuid` — dependency-free UUIDv4.
- `Exceptions\BabelQueueException` and `UnknownUrnException`.
- Golden conformance fixtures under `tests/fixtures/`.

### Notes
- Pre-1.0: the public API may change before the `1.0.0` tag.
- Framework-agnostic core. Requires PHP `^8.2` and `ext-json` only — no heavy deps.
- Framework adapters (`babelqueue/laravel`, `babelqueue/symfony`) build on this.

[Unreleased]: https://github.com/BabelQueue/php-sdk/compare/v1.9.0...HEAD
[1.9.0]: https://github.com/BabelQueue/php-sdk/compare/v1.8.0...v1.9.0
[1.8.0]: https://github.com/BabelQueue/php-sdk/compare/v1.7.0...v1.8.0
[1.7.0]: https://github.com/BabelQueue/php-sdk/compare/v1.6.0...v1.7.0
[1.6.0]: https://github.com/BabelQueue/php-sdk/compare/v1.5.0...v1.6.0
[1.5.0]: https://github.com/BabelQueue/php-sdk/compare/v1.4.0...v1.5.0
[1.4.0]: https://github.com/BabelQueue/php-sdk/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/BabelQueue/php-sdk/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/BabelQueue/php-sdk/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/BabelQueue/php-sdk/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/BabelQueue/php-sdk/compare/v0.3.0...v1.0.0
[0.3.0]: https://github.com/BabelQueue/php-sdk/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/BabelQueue/php-sdk/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/BabelQueue/php-sdk/releases/tag/v0.1.0
