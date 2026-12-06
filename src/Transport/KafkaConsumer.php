<?php

declare(strict_types=1);

namespace BabelQueue\Transport;

use BabelQueue\Codec\EnvelopeCodec;
use BabelQueue\Consume\DeadLetterWriteFailed;
use BabelQueue\Consume\Dispatcher;
use BabelQueue\Consume\TerminalDrop;
use BabelQueue\Contracts\DeadLetterObserver;
use BabelQueue\DeadLetter\PoisonBody;
use BabelQueue\Exceptions\UnknownUrnException;
use InvalidArgumentException;
use Throwable;

/**
 * A framework-less **Apache Kafka** consumer — PHP's path to the §6 binding's consume side over
 * `ext-rdkafka`, the counterpart to {@see KafkaTransport} (produce).
 *
 * **GR-7 note:** like the producer, the only viable PHP Kafka client is the **C extension**
 * `ext-rdkafka` (ADR-0019), so this is opt-in behind the one-method {@see KafkaConsumerClient}
 * seam — the consumer itself stays dependency-free and unit-tests against a fake.
 *
 * Consume is **process-then-commit** (at-least-once, §6): {@see self::consume()} polls a record,
 * runs the handler, and commits the offset only on success; on a thrown handler it leaves the
 * record **uncommitted**, so it is re-delivered on the next restart/rebalance. Per §6 the
 * **`attempts` counter is the `bq-attempts` header (authoritative — Kafka has no native delivery
 * count), falling back to the body's `attempts`** when the header is absent — note this is *not* a
 * `max` (the header overrides even when lower), unlike §5 Pulsar. The reconciled value is exposed
 * via {@see KafkaMessage::attempts()} so a handler can implement its own retry-topic / DLQ policy.
 *
 * URN dispatch, `on_unknown_urn` and DLQ routing can be handled by the framework-less
 * {@see \BabelQueue\Consume\Dispatcher} runtime (or a framework adapter): it is callable, so
 * `consume($dispatcher, $shouldStop)` routes on `bq-job` via the body's `job` URN
 * ({@see EnvelopeCodec::urn()}). The §6.4/§6.5 retry-topic delay/backoff + DLQ tier is the
 * {@see KafkaRetryRouter} (route a failure to `<topic>.retry.<n>` / `<topic>.dlq`) plus the
 * {@see KafkaRetryConsumer} (wait the tier delay, re-inject into the work topic).
 *
 * **Version gate (§6.7).** Before the body is decoded the `bq-schema-version` record header is read.
 * A missing or blank value (empty or only ASCII whitespace) changes nothing; any value other than
 * {@see EnvelopeCodec::SCHEMA_VERSION} (`"2"`, `"x"`, `"01"`, ...; exact string match) leaves the body
 * undecoded and yields a message whose routing URN is the reserved
 * {@see self::UNSUPPORTED_SCHEMA_URN_PREFIX}`<value>`. No handler owns it, so the Dispatcher takes its
 * existing unknown-URN path (`on_unknown_urn`: dead-letter / ...), and the error names the rejected
 * version. The envelope of such a message is only `['raw' => <body>, 'attempts' => n]`, so a
 * dead-letter copy keeps the producer's bytes in the same `{"raw": ...}` shape as a poison body.
 *
 * **Poison and identity-less bodies (ADR-0034 §10, §6.5).** After the version gate and before the
 * handler sees anything, the raw value is classified with {@see KafkaBodyClassifier}. A body that is
 * not {@see KafkaBodyClassifier::OK} (undecodable, wrong-typed member, or no `job`/`urn` identity)
 * never reaches the handler: it is written to `<topic>.dlq` with `dead_letter.reason = poison` (the
 * raw JSON object verbatim, else `{"raw": "<body>"}`; original headers and record key carried
 * byte-for-byte) and only then is its offset committed. {@see self::receive()} returns null for such
 * a record, exactly as for an idle poll, so {@see self::consume()} simply moves on. DLQ routing is
 * opt-in: with no `$deadLetterProducer` the record degrades to commit-and-drop (§6.5), so it is never
 * redelivered in a loop. If the DLQ write itself throws, the offset is **not** committed and the
 * exception propagates (a later commit would otherwise silently skip the record).
 *
 * **The DLQ topic is the consumer's own topic** (ADR-0036 decision 3), never the body's `meta.queue` and never
 * `default.dlq`: the frame's `topic`, else the `$topic` argument, else the client's single subscribed topic
 * ({@see KafkaSubscriptionDescriptor}). When none of them names it (a multi-topic subscription is ambiguous), the
 * record is committed and dropped with an `error_log` line (section 6.5), so a partition is never wedged.
 *
 * **A drop is logged, and no retry is unbounded (ADR-0044).** Committing a record that was neither handled nor
 * kept (a poison record with no DLQ, or one whose topic cannot be named; a handler failure that used up its attempts
 * with no DLQ and no retry tiers) is a *terminal drop*: it writes exactly one warning through `$onDrop` (default
 * `error_log`, {@see TerminalDrop}) carrying `reason` (`exhausted` | `unknown_urn` | `dead_letter_disabled`),
 * `meta_id`, `trace_id`, `queue` and `attempts`.
 *
 * **Bounded in-place retry: whenever there is no retry tier** (broker-bindings.md section 6.5 "No tiers and no DLQ").
 * When the handler of a valid envelope throws, {@see self::consume()} hands the same record to the handler again (the
 * offset is not committed in between: the client has no "read this offset again" seam, and a later commit would
 * silently pass a record that was left behind), up to `$maxAttempts` deliveries in this process (at least the
 * `bq-attempts` the record carries plus one). The first failure writes nothing. At the bound the record is *ended*
 * and the offset committed, so the partition never stalls and nothing vanishes unlogged:
 *
 *  - handler is a {@see \BabelQueue\Consume\Dispatcher} with a `DeadLetterPublisher`: the record is written to
 *    `<topic>.dlq` (`dead_letter.attempts` = the count). Each in-place delivery is handed over with `attempts` raised
 *    by one, and the bound is the **Dispatcher's own `maxAttempts`** (it dead-lettering at its cap, lower or higher than
 *    this consumer's); only a Dispatcher cap of 0 ("no cap") falls back to this consumer's `$maxAttempts`;
 *  - any other handler (no DLQ on the handler failure path): one `exhausted` / `unknown_urn` warning and a commit
 *    (a terminal drop, {@see TerminalDrop}).
 *
 * The bound is off only when a `$retryRouter` is given (tiers exist, the router owns the retry / DLQ decision and its
 * attempts counter) or with `$maxAttempts: null`; a throwing handler then leaves the record uncommitted, exactly as
 * before, with a one-line warning. A `$deadLetterProducer` does not switch it off: that producer only receives
 * poison records, never a handler failure. A failed DLQ / retry write ({@see DeadLetterWriteFailed}) is never counted
 * or dropped: the record stays unsettled. A counter that restarts with the process still guarantees that one record
 * cannot loop within one process.
 */
final class KafkaConsumer
{
    /**
     * Reserved routing URN prefix for a record rejected by the §6.7 version gate; the rejected
     * `bq-schema-version` value is appended. No handler is ever registered for it.
     */
    public const UNSUPPORTED_SCHEMA_URN_PREFIX = 'babelqueue:unsupported-schema-version:';

    /**
     * @param  KafkaProducer|null  $deadLetterProducer  where poison / identity-less records are dead-lettered
     *                                                  (a {@see KeyedKafkaProducer} also carries the record key);
     *                                                  null = commit-and-drop (§6.5, DLQ is opt-in)
     * @param  string  $dlqSuffix  the dead-letter-topic suffix (`<topic>.dlq`)
     * @param  string|null  $topic  the topic this consumer reads, used when a record frame carries no `topic`; null = ask
     *                              the client ({@see KafkaSubscriptionDescriptor}, single-topic subscriptions only)
     * @param  DeadLetterObserver|null  $observer  told once per poison record the producer accepted for `<topic>.dlq`
     *                                              (ADR-0039 section 5.1); a throwing observer is logged and ignored
     * @param  int|null  $maxAttempts  total deliveries a record whose handler keeps failing gets in
     *                                  {@see self::consume()} when there is no retry tier, the first included, before it
     *                                  is dead-lettered (a Dispatcher with a publisher) or dropped with a warning
     *                                  (ADR-0044) and committed; at least 1; null = never apply the bound. A
     *                                  {@see Dispatcher} handler with a publisher uses its own `maxAttempts` instead
     *                                  (this one only when that is 0)
     * @param  KafkaRetryRouter|null  $retryRouter  the router the handler routes failures through; its presence means
     *                                             retry tiers exist, so the in-place bound is not applied
     * @param  \Closure|null  $onDrop  `fn(string $record, string $reason): void`, told of every terminal drop with the
     *                                 rendered warning ({@see TerminalDrop}); null = `error_log`
     */
    public function __construct(
        private readonly KafkaConsumerClient $client,
        private readonly ?KafkaProducer $deadLetterProducer = null,
        private readonly string $dlqSuffix = '.dlq',
        private readonly ?string $topic = null,
        private readonly ?DeadLetterObserver $observer = null,
        private readonly ?int $maxAttempts = 3,
        private readonly ?\Closure $onDrop = null,
        private readonly ?KafkaRetryRouter $retryRouter = null,
    ) {
        if ($maxAttempts !== null && $maxAttempts < 1) {
            throw new InvalidArgumentException('maxAttempts must be at least 1: a Kafka record that keeps failing must end (ADR-0044).');
        }
    }


    /**
     * Poll and decode the next record, with §6 `attempts` reconciled onto the envelope (the
     * `bq-attempts` header wins, else the body's own), or null if none arrived within the poll
     * timeout. A poison / identity-less record is dead-lettered and committed here (see the class
     * docblock) and also yields null: it is never handed to the caller.
     */
    public function receive(): ?KafkaMessage
    {
        $raw = $this->client->receive();

        if ($raw === null) {
            return null;
        }

        // §6.7: gate on bq-schema-version before the body is decoded.
        $rejectedVersion = self::unsupportedSchemaVersion($raw['headers']['bq-schema-version'] ?? null);
        if ($rejectedVersion !== null) {
            $rejectedAttempts = $raw['headers']['bq-attempts'] ?? null;

            return new KafkaMessage(
                [
                    'raw' => $raw['payload'],
                    'attempts' => is_string($rejectedAttempts) && $rejectedAttempts !== '' ? (int) $rejectedAttempts : 0,
                ],
                $raw['headers'],
                $raw['payload'],
                self::UNSUPPORTED_SCHEMA_URN_PREFIX . $rejectedVersion,
                $raw['key'] ?? null,
                $this->sourceTopic($raw),
            );
        }

        // ADR-0034 §10: poison and no_identity share one fate - DLQ with reason `poison`, no handler.
        if (KafkaBodyClassifier::classify($raw['payload']) !== KafkaBodyClassifier::OK) {
            $this->quarantine($raw);

            return null;
        }

        $envelope = EnvelopeCodec::decode($raw['payload']);

        // §6: the bq-attempts header is authoritative (Kafka has no native delivery count); fall
        // back to the body only when the header is absent. NOT a max — the header overrides.
        $header = $raw['headers']['bq-attempts'] ?? null;
        if ($header !== null && $header !== '') {
            $envelope['attempts'] = (int) $header;
        }

        // Carry the raw bq- headers so the §6.4/§6.5 retry-topic machinery can recover a retry
        // record's original work topic (bq-original-topic) across hops.
        return new KafkaMessage($envelope, $raw['headers'], $raw['payload'], null, $raw['key'] ?? null, $this->sourceTopic($raw));
    }

    /**
     * The topic a record was read from: the frame's `topic`, else the configured `$topic`, else the client's single
     * subscribed topic. Null when none of them says (a multi-topic subscription is ambiguous).
     *
     * @param  array{payload: string, headers: array<string, string>, key?: string|null, topic?: string|null}  $raw
     */
    private function sourceTopic(array $raw): ?string
    {
        $topic = $raw['topic'] ?? null;
        if (is_string($topic) && $topic !== '') {
            return $topic;
        }
        if ($this->topic !== null && $this->topic !== '') {
            return $this->topic;
        }
        if ($this->client instanceof KafkaSubscriptionDescriptor) {
            $topics = array_values(array_filter($this->client->subscribedTopics(), static fn (string $t): bool => $t !== ''));
            if (count($topics) === 1) {
                return $topics[0];
            }
        }

        return null;
    }

    /**
     * Dead-letter a poison / identity-less record (when a producer is configured) and commit its
     * offset. The DLQ write comes first; if it throws, nothing is committed.
     *
     * @param  array{payload: string, headers: array<string, string>, key?: string|null, topic?: string|null}  $raw
     */
    private function quarantine(array $raw): void
    {
        if ($this->deadLetterProducer !== null) {
            $topic = $this->sourceTopic($raw);
            if ($topic === null) {
                // ADR-0036 decision 3: the DLQ is `<consumer queue>.dlq`, never the body's `meta.queue`, never
                // `default.dlq`. With no queue to name it this is the "no publisher" case of section 6.5: commit and
                // drop, loudly. Throwing instead would leave the offset uncommitted and wedge the partition.
                $this->logDrop(TerminalDrop::describeRaw(
                    TerminalDrop::DEAD_LETTER_DISABLED,
                    $raw['payload'],
                    null,
                    $this->headerAttempts($raw['headers']) + 1,
                    'a poison Kafka record was dropped: the topic it was read from is unknown (no "topic" in the receive() frame, no $topic, no single-topic KafkaSubscriptionDescriptor), so no <topic>' . $this->dlqSuffix . ' can be named',
                ), TerminalDrop::DEAD_LETTER_DISABLED);
                $this->commit();

                return;
            }

            $headerAttempts = $raw['headers']['bq-attempts'] ?? null;
            $attempts = is_string($headerAttempts) && $headerAttempts !== '' ? (int) $headerAttempts : 0;

            // The copy is built by PoisonBody, which cannot fail on the body (invalid UTF-8, 1e400, ...):
            // a deterministic encode error must not stop the commit below, or the partition would wedge.
            KafkaProduce::send(
                $this->deadLetterProducer,
                $topic . $this->dlqSuffix,
                PoisonBody::annotate($raw['payload'], 'poison', null, $topic, $attempts),
                $raw['headers'],
                (int) round(microtime(true) * 1000),
                $raw['key'] ?? null,
            );

            $this->notify($topic, $topic . $this->dlqSuffix);
        } else {
            // §6.5: no DLQ, no retry tiers: commit and drop, visibly (a terminal drop, ADR-0044).
            $this->logDrop(TerminalDrop::describeRaw(
                TerminalDrop::DEAD_LETTER_DISABLED,
                $raw['payload'],
                $this->sourceTopic($raw),
                $this->headerAttempts($raw['headers']) + 1,
                'a poison Kafka record and dead-lettering is off',
            ), TerminalDrop::DEAD_LETTER_DISABLED);
        }

        $this->commit();
    }

    /**
     * The `bq-attempts` header of a raw record as an integer (0 when absent or blank).
     *
     * @param  array<string, string>  $headers
     */
    private function headerAttempts(array $headers): int
    {
        $value = $headers['bq-attempts'] ?? null;

        return is_string($value) && $value !== '' ? (int) $value : 0;
    }

    /**
     * Write one terminal-drop warning (ADR-0044): through `$onDrop` when set, else `error_log`.
     */
    private function logDrop(string $record, string $reason): void
    {
        if ($this->onDrop !== null) {
            ($this->onDrop)($record, $reason);

            return;
        }

        TerminalDrop::log($record);
    }

    /**
     * Tell the observer about a poison record the producer accepted. Whatever it throws is logged and dropped:
     * it must not change the settle outcome, so the commit that follows always runs (ADR-0039 section 5.1).
     */
    private function notify(string $topic, string $deadLetterTopic): void
    {
        if ($this->observer === null) {
            return;
        }

        try {
            $this->observer->deadLettered($topic, $deadLetterTopic, 'poison');
        } catch (Throwable $e) {
            error_log('[babelqueue] The dead-letter observer failed and was ignored: ' . $e::class . ': ' . $e->getMessage());
        }
    }

    /**
     * The `bq-schema-version` value when it is present, non-blank and not the supported version
     * (exact string match against {@see EnvelopeCodec::SCHEMA_VERSION}); null when the body may be decoded.
     */
    private static function unsupportedSchemaVersion(mixed $value): ?string
    {
        if (! is_string($value) || self::isBlankASCII($value)) {
            return null;
        }

        return $value === (string) EnvelopeCodec::SCHEMA_VERSION ? null : $value;
    }

    /**
     * Blank means the empty string or only ASCII whitespace (space, `\t`, `\n`, `\v`, `\f`, `\r`) — the
     * same set in every SDK (GR-5); not `trim()`, whose default set contains `\0` and lacks `\f`.
     */
    private static function isBlankASCII(string $value): bool
    {
        return preg_match('/\A[ \t\n\x0B\f\r]*\z/', $value) === 1;
    }

    /**
     * Commit the offset of the last received record (process-then-commit).
     */
    public function commit(): void
    {
        $this->client->commit();
    }

    /**
     * Run the consume loop: poll each record and pass it to $handler; commit the offset on success
     * (process-then-commit). Idle (null) polls are skipped. The loop runs until $shouldStop() returns true (omit it
     * to run forever, the standard worker model).
     *
     * A handler that throws leaves the offset uncommitted. With no DLQ and no retry tier (see the class docblock) the
     * record is handed to the handler again, up to `$maxAttempts` deliveries, then committed and dropped with one
     * `exhausted` / `unknown_urn` warning; otherwise (a DLQ or tiers own the retry) it is left uncommitted, once, and
     * a warning says so, since a later commit moves past it. A {@see DeadLetterWriteFailed} is never counted: the
     * record stays unsettled.
     *
     * @param  callable(KafkaMessage): void  $handler
     * @param  (callable(): bool)|null  $shouldStop
     */
    public function consume(callable $handler, ?callable $shouldStop = null): void
    {
        $bounded = $this->isBounded();

        while ($shouldStop === null || ! $shouldStop()) {
            $message = $this->receive();

            if ($message === null) {
                continue;
            }

            $this->deliver($handler, $message, $bounded);
        }
    }

    /**
     * Whether a failing handler is retried in place and then ended by this consumer: whenever the record has no
     * retry tier to go to. The poison-only `$deadLetterProducer` does not count (it never receives a handler
     * failure); a {@see Dispatcher} with a `DeadLetterPublisher` ends it by dead-lettering at the bound
     * ({@see self::deliver()}), a plain handler by a logged drop.
     */
    private function isBounded(): bool
    {
        return $this->maxAttempts !== null && $this->retryRouter === null;
    }

    private function deliver(callable $handler, KafkaMessage $message, bool $bounded): void
    {
        $deliveries = 0;
        $carried = $message->attempts();
        $dispatcher = $handler instanceof Dispatcher && $handler->hasDeadLetters() ? $handler : null;
        // One bound, one source: a Dispatcher with a publisher decides with its own `maxAttempts` (the consumer's applies
        // only when the Dispatcher has no cap, 0); every other handler uses the consumer's.
        $bound = $dispatcher !== null && $dispatcher->maxAttempts() > 0 ? $dispatcher->maxAttempts() : (int) $this->maxAttempts;

        while (true) {
            $deliveries++;
            // The delivery count: this process's deliveries of the record, at least the attempts it carries plus one.
            $counted = max($deliveries, $carried + 1);
            // A Dispatcher counts `attempts() + 1`; tell it how often the same record has been handed over in place,
            // otherwise it never gets to its own cap (bq-attempts does not grow without retry topics).
            $delivered = $dispatcher !== null && $bounded ? $message->withAttempts($counted - 1) : $message;

            try {
                $handler($delivered);
            } catch (DeadLetterWriteFailed $e) {
                // The DLQ / retry write failed: the record stays unsettled so the write is tried again, and it is
                // not a handler failure (ADR-0044: a failed DLQ write is not a terminal drop).
                $this->leaveUncommitted($message, $e);

                return;
            } catch (Throwable $e) {
                if (! $bounded) {
                    // A retry router owns the retry (the caller's policy declined to settle it): at-least-once,
                    // leave the record uncommitted.
                    $this->leaveUncommitted($message, $e);

                    return;
                }

                if ($counted < $bound) {
                    continue; // in place, offset not committed
                }

                try {
                    $this->endExhausted($dispatcher, $delivered, $e, $counted);
                } catch (DeadLetterWriteFailed $writeFailed) {
                    $this->leaveUncommitted($message, $writeFailed);

                    return;
                }
                $this->commitQuietly();

                return;
            }

            $this->commitQuietly();

            return;
        }
    }

    /**
     * The bound is reached: dead-letter through the Dispatcher's publisher, or drop with the ADR-0044 warning.
     *
     * @throws DeadLetterWriteFailed
     */
    private function endExhausted(?Dispatcher $dispatcher, KafkaMessage $message, Throwable $e, int $counted): void
    {
        if ($dispatcher !== null) {
            $dispatcher->settleExhausted($message, $e, $counted);

            return;
        }

        $reason = $e instanceof UnknownUrnException ? TerminalDrop::UNKNOWN_URN : TerminalDrop::EXHAUSTED;
        $this->logDrop(TerminalDrop::describe(
            $message,
            $reason,
            $counted,
            ($e instanceof UnknownUrnException ? 'no handler for the URN' : 'the handler kept failing') . ' and there is no DLQ and no retry tier; the offset was committed',
        ), $reason);
    }

    /**
     * Commit, treating a failed commit like the unsettled record it leaves behind (never retried through the
     * handler, which already succeeded or was dropped).
     */
    private function commitQuietly(): void
    {
        try {
            $this->commit();
        } catch (Throwable $e) {
            error_log('[babelqueue] The Kafka offset commit failed and the record is left uncommitted: ' . $e::class . ': ' . $e->getMessage());
        }
    }

    private function leaveUncommitted(KafkaMessage $message, Throwable $e): void
    {
        error_log(sprintf(
            '[babelqueue] The Kafka record (queue=%s) is left uncommitted after %s: a later commit moves past it unless the client re-reads it',
            $message->queue() ?? '',
            $e::class,
        ));
    }
}
