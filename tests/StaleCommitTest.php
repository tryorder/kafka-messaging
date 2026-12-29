<?php

declare(strict_types=1);

namespace Order\KafkaMessaging\Tests;

use Order\KafkaMessaging\ConsumedMessage;
use Order\KafkaMessaging\Contracts\ConsumerDriverInterface;
use Order\KafkaMessaging\Drivers\RdKafkaConsumerDriver;
use Order\KafkaMessaging\Envelope;
use Order\KafkaMessaging\Exceptions\StaleCommitException;
use Order\KafkaMessaging\InMemoryIdempotencyStore;
use Order\KafkaMessaging\KafkaConsumer;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class StaleCommitTest extends TestCase
{
    public function testStaleCommitKeepsConsumingAndTheRedeliveryIsDeduplicated(): void
    {
        $handled = [];
        // m1's commit is refused by a rebalance, then m1 is redelivered.
        $driver = $this->driver(
            [$this->message('m1', 0), $this->message('m1', 0), $this->message('m2', 1)],
            [new StaleCommitException('Broker: Specified group generation id is not valid', 22)],
        );

        $counts = $this->consumer($driver, $handled)->run();

        $this->assertSame(['m1', 'm2'], $handled, 'handled once each');
        $this->assertSame(['processed' => 2, 'duplicate' => 1], $counts);
        $this->assertSame([0, 1], $driver->committed);
    }

    public function testAnyOtherCommitErrorStillStopsTheConsumer(): void
    {
        $handled = [];
        $driver = $this->driver([$this->message('m1', 0)], [new \RuntimeException('Broker: Group authorization failed', 30)]);

        $this->expectExceptionMessage('Group authorization failed');
        $this->consumer($driver, $handled)->run();
    }

    #[DataProvider('codes')]
    public function testOnlyRebalanceCodesAreStale(int $code, bool $stale): void
    {
        $this->assertSame($stale, RdKafkaConsumerDriver::isStaleCommit($code));
    }

    /** @return array<string, array{int, bool}> */
    public static function codes(): array
    {
        return [
            'illegal generation' => [22, true],
            'unknown member' => [25, true],
            'rebalance in progress' => [27, true],
            'assignment lost' => [-142, true],
            'group authorization failed' => [30, false],
            'fenced instance id' => [82, false],
            'transport' => [-195, false],
        ];
    }

    /** @param list<string> $handled */
    private function consumer(ConsumerDriverInterface $driver, array &$handled): KafkaConsumer
    {
        return KafkaConsumer::group('svc-test')
            ->driver($driver)
            ->subscribe(['cart.events'])
            ->withIdempotency(new InMemoryIdempotencyStore())
            ->onAnyEvent(function (Envelope $e) use (&$handled): void {
                $handled[] = $e->messageId;
            });
    }

    private function message(string $id, int $offset): ConsumedMessage
    {
        return new ConsumedMessage('cart.events', 'k', [
            'event_type' => 'MissingCartEvent', 'tenant' => 't1', 'message_id' => $id,
        ], json_encode(['tenant' => 't1', 'data' => []], JSON_THROW_ON_ERROR), 0, $offset);
    }

    /**
     * @param list<ConsumedMessage> $queue
     * @param list<\Throwable> $commitErrors thrown by the first commits, in order
     */
    private function driver(array $queue, array $commitErrors): ConsumerDriverInterface
    {
        return new class($queue, $commitErrors) implements ConsumerDriverInterface {
            /** @var list<int> */
            public array $committed = [];

            public function __construct(private array $queue, private array $commitErrors)
            {
            }

            public function subscribe(string $group, array $topics): void
            {
            }

            public function poll(int $timeoutMs): ?ConsumedMessage
            {
                return array_shift($this->queue);
            }

            public function commit(ConsumedMessage $message): void
            {
                if ($this->commitErrors !== []) {
                    throw array_shift($this->commitErrors);
                }
                $this->committed[] = $message->offset;
            }
        };
    }
}
