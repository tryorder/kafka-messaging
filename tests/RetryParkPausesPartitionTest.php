<?php

declare(strict_types=1);

namespace Order\KafkaMessaging\Tests;

use Order\KafkaMessaging\ConsumedMessage;
use Order\KafkaMessaging\Contracts\PausableConsumerDriverInterface;
use Order\KafkaMessaging\Envelope;
use Order\KafkaMessaging\KafkaConsumer;
use Order\KafkaMessaging\MessageProcessor;
use PHPUnit\Framework\TestCase;

/**
 * The retry daemon used to sleep on a message until its x-retry-not-before.
 * A 600 s round slept past max.poll.interval.ms (300 s): the consumer was
 * evicted from its group, the next commit failed with "Unknown member" and
 * the pod restarted, and every other partition waited meanwhile (seen on
 * stage svc-promocodes, 2026-12-20). With a pausable driver the message is
 * held, only its partition is paused, and polling goes on.
 */
final class RetryParkPausesPartitionTest extends TestCase
{
    private const TOPIC = 'svc-x.order.events.retry';
    private const NOW = 1_800_000_000;

    private int $now = self::NOW;

    public function testAFutureMessageParksOnlyItsPartitionAndNeverSleeps(): void
    {
        $driver = $this->driver();
        $driver->feed($this->message(0, 10, notBefore: self::NOW + 600, id: 'late'));
        $driver->feed($this->message(1, 20, notBefore: self::NOW - 1, id: 'ready'));

        $handled = [];
        $counts = $this->consumer($driver, $handled, $slept)->run();

        $this->assertSame([], $slept, 'never sleeps');
        $this->assertSame(['ready', 'late'], $handled, 'the other partition is not blocked');
        $this->assertSame(['processed' => 2], $counts);
        $this->assertSame(['20', '10'], array_map(fn ($m) => (string) $m->offset, $driver->committed));
        $this->assertSame([self::TOPIC . '#0'], $driver->pauses);
        $this->assertSame([self::TOPIC . '#0'], $driver->resumes);
        $this->assertGreaterThanOrEqual(self::NOW + 600, $this->now, 'processed only once eligible');
    }

    public function testMessagesBehindAParkedOneKeepTheirPartitionOrder(): void
    {
        $driver = $this->driver();
        $driver->feed($this->message(0, 1, notBefore: self::NOW + 60, id: 'first'));
        $driver->feed($this->message(0, 2, notBefore: self::NOW - 1, id: 'second'));

        $handled = [];
        $this->consumer($driver, $handled, $slept)->run();

        $this->assertSame(['first', 'second'], $handled);
        $this->assertSame(['1', '2'], array_map(fn ($m) => (string) $m->offset, $driver->committed));
    }

    public function testAPartitionRebalancedAwayWhileParkedIsDroppedUncommitted(): void
    {
        $driver = $this->driver();
        $driver->feed($this->message(0, 10, notBefore: self::NOW + 60, id: 'late'));
        $driver->revokeAfterPause = true;

        $handled = [];
        $counts = $this->consumer($driver, $handled, $slept)->run();

        $this->assertSame([], $handled, 'the new owner redelivers it');
        $this->assertSame([], $driver->committed);
        $this->assertSame([], $counts);
    }

    public function testEligibleMessagesAreNotPaused(): void
    {
        $driver = $this->driver();
        $driver->feed($this->message(0, 1, notBefore: self::NOW - 5, id: 'a'));
        $driver->feed($this->message(0, 2, notBefore: 0, id: 'b'));

        $handled = [];
        $this->consumer($driver, $handled, $slept)->run();

        $this->assertSame(['a', 'b'], $handled);
        $this->assertSame([], $driver->pauses);
    }

    /**
     * @param list<string> $handled
     * @param list<int>|null $slept
     */
    private function consumer(PausableConsumerDriverInterface $driver, array &$handled, ?array &$slept): KafkaConsumer
    {
        $slept = [];

        return KafkaConsumer::group('svc-x')
            ->driver($driver)
            ->subscribe([self::TOPIC])
            ->onEvent('OrderCreatedEvent', function (Envelope $e) use (&$handled): void {
                $handled[] = $e->data['id'];
            })
            ->honorRetryDelays(
                function (int $s) use (&$slept): void {
                    $slept[] = $s;
                },
                fn (): int => $this->now,
            );
    }

    private function message(int $partition, int $offset, int $notBefore, string $id): ConsumedMessage
    {
        $e = Envelope::create('foz', ['id' => $id], 'OrderCreatedEvent', 'service-order');

        return new ConsumedMessage(
            topic: self::TOPIC,
            key: 'foz',
            headers: array_merge($e->toHeaders(), [
                MessageProcessor::HEADER_ORIGINAL_TOPIC => 'order.events',
                MessageProcessor::HEADER_RETRY_ROUND => '3',
                MessageProcessor::HEADER_RETRY_NOT_BEFORE => (string) $notBefore,
            ]),
            payload: $e->toPayload(),
            partition: $partition,
            offset: $offset,
        );
    }

    /**
     * In-memory driver with librdkafka's pause semantics: a paused partition
     * yields nothing until resumed, then continues after the last message
     * poll() returned. An idle poll advances the test clock by 30 s, standing
     * in for the poll timeout.
     */
    private function driver(): object
    {
        $test = $this;

        return new class($test) implements PausableConsumerDriverInterface {
            /** @var list<ConsumedMessage> */
            private array $queue = [];
            /** @var array<string, true> */
            private array $paused = [];
            /** @var array<string, true> */
            private array $revoked = [];
            /** @var list<ConsumedMessage> */
            public array $committed = [];
            /** @var list<string> */
            public array $pauses = [];
            /** @var list<string> */
            public array $resumes = [];
            public bool $revokeAfterPause = false;
            private int $idlePolls = 0;

            public function __construct(private readonly RetryParkPausesPartitionTest $test)
            {
            }

            public function feed(ConsumedMessage $m): void
            {
                $this->queue[] = $m;
            }

            public function subscribe(string $group, array $topics): void
            {
            }

            public function poll(int $timeoutMs): ?ConsumedMessage
            {
                foreach ($this->queue as $i => $m) {
                    if (!isset($this->paused[$m->topic . '#' . $m->partition])) {
                        array_splice($this->queue, $i, 1);

                        return $m;
                    }
                }
                if (++$this->idlePolls > 1000) {
                    throw new \RuntimeException('consumer never released the parked partition');
                }
                $this->test->advance(30);

                return null;
            }

            public function commit(ConsumedMessage $message): void
            {
                $this->committed[] = $message;
            }

            public function pause(string $topic, int $partition): void
            {
                $this->paused[$topic . '#' . $partition] = true;
                $this->pauses[] = $topic . '#' . $partition;
                if ($this->revokeAfterPause) {
                    $this->revoked[$topic . '#' . $partition] = true;
                }
            }

            public function resume(string $topic, int $partition): void
            {
                unset($this->paused[$topic . '#' . $partition]);
                $this->resumes[] = $topic . '#' . $partition;
            }

            public function isAssigned(string $topic, int $partition): bool
            {
                return !isset($this->revoked[$topic . '#' . $partition]);
            }
        };
    }

    public function advance(int $seconds): void
    {
        $this->now += $seconds;
    }
}
