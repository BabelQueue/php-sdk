<?php

declare(strict_types=1);

namespace BabelQueue\Consume;

use BabelQueue\Contracts\ConsumedMessage;
use BabelQueue\Contracts\HasQueue;
use BabelQueue\Contracts\HasRawBody;

/**
 * The warning record of a **terminal drop** (ADR-0044 decision 2): the SDK itself finishes (acknowledges or
 * commits) a message that was not handled and is kept nowhere, because the DLQ is off or has no target.
 *
 * One record per drop, written to `error_log` unless the caller supplies its own sink. The text carries the five
 * fields as `key=value` pairs, so a log reader (and the conformance `expect.logged` matcher) finds them:
 *
 *     [babelqueue] Terminal drop: reason=exhausted meta_id=m-1 trace_id=t-1 queue=orders attempts=3 -- <detail>
 *
 * `reason` is {@see self::EXHAUSTED}, {@see self::UNKNOWN_URN} or {@see self::DEAD_LETTER_DISABLED}. `meta_id` and
 * `trace_id` are empty when the body is not an envelope; `attempts` is empty when it is not known. The body is
 * never logged, and every value taken from the message is stripped of control characters (a body is untrusted,
 * a newline in a `meta.id` must not forge a second log line).
 */
final class TerminalDrop
{
    /** A handler failure (or a poison body on a bounded retry path) reached the cap and there is no DLQ. */
    public const EXHAUSTED = 'exhausted';

    /** An unknown URN under `fail` reached the cap and there is no DLQ. */
    public const UNKNOWN_URN = 'unknown_urn';

    /** The SDK was to dead-letter (the `dead_letter` strategy, a poison body, a version gate) but the DLQ is off. */
    public const DEAD_LETTER_DISABLED = 'dead_letter_disabled';

    private const MAX_FIELD = 256;

    /**
     * The record text for a consumed message.
     *
     * @param  int|null  $attempts  the counted attempts when known
     */
    public static function describe(ConsumedMessage $message, string $reason, ?int $attempts = null, string $detail = ''): string
    {
        $meta = $message->getMeta();
        $metaId = is_string($meta['id'] ?? null) ? $meta['id'] : '';
        $traceId = $message->getTraceId();
        $queue = $message instanceof HasQueue ? ($message->queue() ?? '') : '';
        if ($queue === '' && is_string($meta['queue'] ?? null)) {
            $queue = $meta['queue'];
        }

        if (($metaId === '' || $traceId === '') && $message instanceof HasRawBody) {
            [$bodyMetaId, $bodyTraceId] = self::identityOf($message->rawBody());
            $metaId = $metaId === '' ? $bodyMetaId : $metaId;
            $traceId = $traceId === '' ? $bodyTraceId : $traceId;
        }

        return self::format($reason, $metaId, $traceId, $queue, $attempts, $detail);
    }

    /**
     * The record text for a raw record that never became a message (a poison Kafka record).
     */
    public static function describeRaw(string $reason, ?string $body, ?string $queue, ?int $attempts = null, string $detail = ''): string
    {
        [$metaId, $traceId] = self::identityOf($body);

        return self::format($reason, $metaId, $traceId, $queue ?? '', $attempts, $detail);
    }

    /**
     * Write the record to `error_log`.
     */
    public static function log(string $record): void
    {
        error_log($record);
    }

    private static function format(string $reason, string $metaId, string $traceId, string $queue, ?int $attempts, string $detail): string
    {
        return sprintf(
            '[babelqueue] Terminal drop: reason=%s meta_id=%s trace_id=%s queue=%s attempts=%s%s',
            $reason,
            self::clean($metaId),
            self::clean($traceId),
            self::clean($queue),
            $attempts === null ? '' : (string) $attempts,
            $detail === '' ? '' : ' -- ' . self::clean($detail),
        );
    }

    /**
     * `meta.id` and `trace_id` of a body that is a JSON object; empty strings otherwise (never throws).
     *
     * @return array{0: string, 1: string}
     */
    private static function identityOf(?string $body): array
    {
        if ($body === null || $body === '') {
            return ['', ''];
        }

        $decoded = json_decode($body, true);
        if (! is_array($decoded)) {
            return ['', ''];
        }

        $meta = $decoded['meta'] ?? null;
        $metaId = is_array($meta) && is_string($meta['id'] ?? null) ? $meta['id'] : '';
        $traceId = is_string($decoded['trace_id'] ?? null) ? $decoded['trace_id'] : '';

        return [$metaId, $traceId];
    }

    private static function clean(string $value): string
    {
        $value = preg_replace('/[\x00-\x1F\x7F]+/', ' ', $value) ?? '';

        if (strlen($value) <= self::MAX_FIELD) {
            return $value;
        }

        $valid = preg_match('//u', $value) === 1;
        $value = substr($value, 0, self::MAX_FIELD);

        // Never cut a multi-byte character in half: drop the incomplete tail of a value that was valid UTF-8.
        while ($valid && $value !== '' && preg_match('//u', $value) !== 1) {
            $value = substr($value, 0, -1);
        }

        return $value;
    }
}
