<?php

declare(strict_types=1);

namespace BabelQueue\Tests\Consume;

use BabelQueue\Consume\TerminalDrop;
use PHPUnit\Framework\TestCase;

final class TerminalDropTest extends TestCase
{
    public function test_a_long_field_is_cut_on_a_character_boundary(): void
    {
        // 255 ASCII bytes then a two-byte character: a byte cut at 256 would leave half of it.
        $id = str_repeat('a', 255) . 'é';

        $record = TerminalDrop::describeRaw('exhausted', '{"meta":{"id":"' . $id . '"}}', 'orders', 3);

        $this->assertSame(1, preg_match('//u', $record), 'the record is valid UTF-8');
        $this->assertStringContainsString('meta_id=' . str_repeat('a', 255) . ' ', $record);
        $this->assertStringNotContainsString('é', $record);
    }

    public function test_a_field_that_fits_is_kept_whole_and_control_characters_are_replaced(): void
    {
        $record = TerminalDrop::describeRaw('unknown_urn', '{"trace_id":"é\u000a\u0007x","meta":{"id":"' . str_repeat('é', 128) . '"}}', 'q', null);

        $this->assertStringContainsString('meta_id=' . str_repeat('é', 128) . ' ', $record);
        $this->assertStringContainsString('trace_id=é x ', $record);
        $this->assertStringContainsString('attempts=', $record);
    }
}
