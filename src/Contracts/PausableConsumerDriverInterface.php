<?php

declare(strict_types=1);

namespace Order\KafkaMessaging\Contracts;

/**
 * A consumer driver that can stop fetching one partition while the others go
 * on. The retry daemon uses it to park a message that is not eligible yet
 * (x-retry-not-before) without sleeping: sleeping blocks every partition and,
 * past max.poll.interval.ms (300 s by default), gets the consumer evicted
 * from its group.
 *
 * Contract for pause(): messages of that partition already fetched but not
 * yet returned by poll() are dropped, and after resume() fetching continues
 * right after the last message poll() returned for it. That is librdkafka's
 * behaviour (pause stores the application position as the next fetch
 * position and bumps the partition version, discarding stale prefetched
 * messages).
 */
interface PausableConsumerDriverInterface extends ConsumerDriverInterface
{
    public function pause(string $topic, int $partition): void;

    public function resume(string $topic, int $partition): void;

    /**
     * Whether this consumer still owns the partition. False after a rebalance
     * moved it elsewhere: a message parked for it must then be dropped
     * uncommitted, because the new owner redelivers it.
     */
    public function isAssigned(string $topic, int $partition): bool;
}
