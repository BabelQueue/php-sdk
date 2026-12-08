<?php

declare(strict_types=1);

namespace BabelQueue\Tests;

use BabelQueue\Codec\EnvelopeCodec;
use BabelQueue\Codec\StrictBodyClassifier;
use BabelQueue\Transport\KafkaBodyClassifier;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * ADR-0045 (X-30): a `\uXXXX` escape for a surrogate that is not part of a valid pair makes the body poison, in any
 * JSON string (a member name or a value, at any depth). PHP's `json_decode` already refuses such a body
 * (`JSON_ERROR_UTF16`), so the core decoder and the strict classifier agree with the `identity_verdict` section
 * without a scan of their own; these tests pin that, so a change of the decode path cannot silently lose it.
 */
final class LoneSurrogateTest extends TestCase
{
    /**
     * @return array<string, array{0: string}>
     */
    public static function loneSurrogateBodies(): array
    {
        $env = static fn (string $data): string => '{"job":"urn:babel:orders:created","trace_id":"t","data":' . $data . ',"meta":{"id":"m","queue":"orders","lang":"php","schema_version":1,"created_at":1},"attempts":0}';

        return [
            'lone high in a data value' => [$env('{"a":"\ud800"}')],
            'lone low in a data value' => [$env('{"a":"\udc00"}')],
            'upper case hex' => [$env('{"a":"\uD800"}')],
            'high followed by a non-low escape' => [$env('{"a":"\ud800A"}')],
            'high followed by a literal character' => [$env('{"a":"\ud800A"}')],
            'reversed pair' => [$env('{"a":"\udc00\ud800"}')],
            'two highs in a row' => [$env('{"a":"\ud800\ud800"}')],
            'in a data member name' => [$env('{"\ud800":1}')],
            'nested in an array' => [$env('{"a":[{"b":"\ud800"}]}')],
            'lone surrogate after a valid pair' => [$env('{"a":"😀\ud800"}')],
            'in an unknown top-level member name' => ['{"job":"urn:babel:x","\ud800":1}'],
            'in an unknown top-level member value' => ['{"job":"urn:babel:x","extra":"\udc00"}'],
            'in job' => ['{"job":"urn:babel:\ud800"}'],
            'in trace_id' => ['{"job":"urn:babel:x","trace_id":"\ud800"}'],
            'in meta.id' => ['{"job":"urn:babel:x","meta":{"id":"\ud800"}}'],
        ];
    }

    #[DataProvider('loneSurrogateBodies')]
    public function test_a_lone_surrogate_escape_is_poison(string $body): void
    {
        $this->assertSame([], EnvelopeCodec::decode($body, static function (): void {
        }), 'the codec refuses it');
        $this->assertTrue(StrictBodyClassifier::isPoison($body), 'the strict classifier calls it poison');
        $this->assertSame(KafkaBodyClassifier::POISON, KafkaBodyClassifier::classify($body));
    }

    /**
     * @return array<string, array{0: string}>
     */
    public static function validBodies(): array
    {
        $env = static fn (string $data): string => '{"job":"urn:babel:orders:created","trace_id":"t","data":' . $data . ',"meta":{"id":"m","queue":"orders","lang":"php","schema_version":1,"created_at":1},"attempts":0}';

        return [
            'a valid pair' => [$env('{"a":"😀"}')],
            'a valid pair, upper case hex' => [$env('{"a":"😀"}')],
            'first and last pair' => [$env('{"a":"𐀀􏿿"}')],
            'the code units just outside the surrogate range' => [$env('{"a":"퟿"}')],
            'an escaped backslash is not an escape' => [$env('{"a":"\\\\ud800"}')],
            'a valid pair in a member name' => [$env('{"😀":1}')],
            'a raw non-BMP character' => [$env('{"a":"😀"}')],
        ];
    }

    #[DataProvider('validBodies')]
    public function test_a_valid_pair_and_the_boundary_code_units_are_not_poison(string $body): void
    {
        $envelope = EnvelopeCodec::decode($body);

        $this->assertSame('urn:babel:orders:created', $envelope['job'] ?? null);
        $this->assertFalse(StrictBodyClassifier::isPoison($body));
        // Re-emitting never alters a character: the decoded text survives an encode and a second decode.
        $this->assertSame($envelope, EnvelopeCodec::decode(EnvelopeCodec::encode($envelope)));
    }
}
