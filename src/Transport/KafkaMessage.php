<?php

declare(strict_types=1);

namespace BabelQueue\Transport;

use BabelQueue\Codec\EnvelopeCodec;
use BabelQueue\Contracts\ConsumedMessage;
use BabelQueue\Contracts\HasHeaders;
use BabelQueue\Contracts\HasQueue;
use BabelQueue\Contracts\HasRawBody;
use BabelQueue\Contracts\HasRecordKey;

/**
 * A record received by {@see KafkaConsumer} — the framework-agnostic, read-only view of the decoded
 * envelope ({@see ConsumedMessage}) plus the §6-reconciled `attempts` counter. On Kafka the
 * **`bq-attempts` record header is authoritative** (Kafka has no native delivery count), falling
 * back to the body's `attempts` only when the header is absent — so a handler can implement its own
 * retry / dead-letter (retry-topic) policy on a poison record.
 *
 * It also carries the raw §6 `bq-` record headers, which the §6.4/§6.5 retry-topic machinery
 * ({@see KafkaRetryRouter}) reads to recover the **work topic** of a record already in the retry
 * chain (`bq-original-topic`) so retries route back to the right work topic across hops. Because it
 * surfaces those record headers via {@see HasHeaders}, it is the consume-side hook through which a
 * W3C `traceparent` carried by {@see KafkaTransport::publishWithHeaders()} reaches
 * {@see \BabelQueue\Otel\Tracing::wrap()} (ADR-0028).
 *
 * For a record rejected by the §6.7 `bq-schema-version` gate the body is never decoded: the routing
 * URN is {@see KafkaConsumer::UNSUPPORTED_SCHEMA_URN_PREFIX} plus the rejected value and the envelope
 * is only `['raw' => <body>, 'attempts' => n]`.
 */
final class KafkaMessage implements ConsumedMessage, HasHeaders, HasQueue, HasRawBody, HasRecordKey
{
    /**
     * @param  array<string, mixed>  $envelope  the decoded envelope, with `attempts` already reconciled
     * @param  array<string, string>  $headers  the raw §6 `bq-` record headers (UTF-8 strings)
     * @param  string|null  $rawBody  the record value as received (kept for poison dead-lettering)
     * @param  string|null  $routedUrn  the URN to route on instead of the body's (the version-gate sentinel), or null
     * @param  string|null  $key  the record key bytes as received (null = null key; '' = a real, empty key)
     * @param  string|null  $topic  the topic the record was read from (the consumer's own queue), when the client
     *                              reported it; names `<topic>.dlq` for the {@see \BabelQueue\Consume\Dispatcher}
     */
    public function __construct(
        private readonly array $envelope,
        private readonly array $headers = [],
        private readonly ?string $rawBody = null,
        private readonly ?string $routedUrn = null,
        private readonly ?string $key = null,
        private readonly ?string $topic = null,
    ) {
    }

    /**
     * A copy that reports `$attempts` as its reconciled attempt count (the envelope's `attempts`); everything else,
     * the raw body and the `bq-` headers included, is unchanged. {@see KafkaConsumer} uses it to tell a
     * {@see \BabelQueue\Consume\Dispatcher} how many times the same record has been handed to the handler in place.
     */
    public function withAttempts(int $attempts): self
    {
        return new self(
            ['attempts' => $attempts] + $this->envelope,
            $this->headers,
            $this->rawBody,
            $this->routedUrn,
            $this->key,
            $this->topic,
        );
    }

    public function getUrn(): string
    {
        return $this->routedUrn ?? EnvelopeCodec::urn($this->envelope);
    }

    public function getTraceId(): string
    {
        $traceId = $this->envelope['trace_id'] ?? '';

        return is_string($traceId) ? $traceId : '';
    }

    /**
     * @return array<string, mixed>
     */
    public function getData(): array
    {
        return is_array($this->envelope['data'] ?? null) ? $this->envelope['data'] : [];
    }

    /**
     * @return array<string, mixed>
     */
    public function getMeta(): array
    {
        return is_array($this->envelope['meta'] ?? null) ? $this->envelope['meta'] : [];
    }

    /**
     * The §6-reconciled attempt count (`bq-attempts` header when present, else the body's own).
     */
    public function attempts(): int
    {
        $attempts = $this->envelope['attempts'] ?? 0;

        return is_int($attempts) ? $attempts : 0;
    }

    /**
     * The raw §6 `bq-` record headers (UTF-8 strings).
     *
     * @return array<string, string>
     */
    public function headers(): array
    {
        return $this->headers;
    }

    /**
     * A single raw §6 `bq-` record header, or null when absent — e.g. `bq-original-topic` on a
     * record already in the retry chain.
     */
    public function header(string $name): ?string
    {
        return $this->headers[$name] ?? null;
    }

    /**
     * The full decoded envelope.
     *
     * @return array<string, mixed>
     */
    public function envelope(): array
    {
        return $this->envelope;
    }

    /**
     * The record key as received, or null when the record had a null key (an empty string is a
     * real, empty key). Native broker metadata — not part of the envelope; the retry / re-inject /
     * dead-letter writes carry it through unchanged ({@see KeyedKafkaProducer}).
     */
    public function recordKey(): ?string
    {
        return $this->key;
    }

    /**
     * The topic this record was read from (a Kafka topic is the BabelQueue queue), or null when the consumer
     * client did not report it. It, not the envelope's `meta.queue`, picks `<queue>.dlq` (ADR-0036 decision 3).
     */
    public function queue(): ?string
    {
        return $this->topic !== null && $this->topic !== '' ? $this->topic : null;
    }

    /**
     * The raw record value as received, or null when it was not captured.
     */
    public function rawBody(): ?string
    {
        return $this->rawBody;
    }
}
