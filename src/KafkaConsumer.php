<?php

declare(strict_types=1);

namespace Order\KafkaMessaging;

use Order\KafkaMessaging\Contracts\ConsumerDriverInterface;
use Order\KafkaMessaging\Contracts\IdempotencyStoreInterface;
use Order\KafkaMessaging\Contracts\PausableConsumerDriverInterface;
use Order\KafkaMessaging\Contracts\ProducerDriverInterface;
use Order\KafkaMessaging\Exceptions\StaleCommitException;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

/**
 * Fluent consumer entry point (03-message-envelope.md §5):
 *
 *   KafkaConsumer::group('svc-payment')
 *       ->driver($driver)
 *       ->subscribe(['order.events'])
 *       ->onEvent('OrderCreatedEvent', $handler)
 *       ->withIdempotency($store)
 *       ->withRetryAndDlq($producerDriver)
 *       ->run();
 */
final class KafkaConsumer
{
    /** @var list<string> */
    private array $topics = [];

    /** @var array<string, callable(Envelope): void> */
    private array $handlers = [];

    private ?ConsumerDriverInterface $driver = null;
    private ?IdempotencyStoreInterface $idempotency = null;
    private ?ProducerDriverInterface $escalationProducer = null;
    private ?\Order\KafkaMessaging\Contracts\ConsumerMetricsInterface $metrics = null;

    /** @var list<callable(Envelope, \Closure): mixed> */
    private array $middleware = [];

    /** @var list<callable(ConsumedMessage): void> */
    private array $beforeCallbacks = [];

    /** @var list<callable(ConsumedMessage, ProcessOutcome): void> */
    private array $afterCallbacks = [];
    private RetryPolicy $retryPolicy;
    private LoggerInterface $logger;

    private function __construct(private readonly string $group)
    {
        $this->retryPolicy = new RetryPolicy();
        $this->logger = new NullLogger();
    }

    public static function group(string $group): self
    {
        if (trim($group) === '') {
            throw new \InvalidArgumentException('Consumer group must not be empty.');
        }

        return new self(trim($group));
    }

    public function driver(ConsumerDriverInterface $driver): self
    {
        $this->driver = $driver;

        return $this;
    }

    /**
     * @param list<string> $topics
     */
    public function subscribe(array $topics): self
    {
        $this->topics = array_values(array_unique(array_merge($this->topics, $topics)));

        return $this;
    }

    /**
     * Register a handler for one event type, or pass MessageProcessor::ANY_EVENT
     * ('*') to register the fallback — see onAnyEvent().
     *
     * @param callable(Envelope): void $handler
     */
    public function onEvent(string $eventType, callable $handler): self
    {
        $this->handlers[$eventType] = $handler;

        return $this;
    }

    /**
     * Handle every event type that has no handler of its own. An exact-match
     * handler always wins. See MessageProcessor::onAnyEvent().
     *
     * @param callable(Envelope): void $handler
     */
    public function onAnyEvent(callable $handler): self
    {
        return $this->onEvent(MessageProcessor::ANY_EVENT, $handler);
    }

    /**
     * Wrap handler execution: fn (Envelope $e, Closure $next) => $next($e).
     * Useful for tenant context, timing, or conditionally skipping messages.
     *
     * @param callable(Envelope, \Closure): mixed $middleware
     */
    public function middleware(callable $middleware): self
    {
        $this->middleware[] = $middleware;

        return $this;
    }

    public function withIdempotency(IdempotencyStoreInterface $store): self
    {
        $this->idempotency = $store;

        return $this;
    }

    public function withRetryAndDlq(ProducerDriverInterface $escalationProducer, ?RetryPolicy $policy = null): self
    {
        $this->escalationProducer = $escalationProducer;
        if ($policy !== null) {
            $this->retryPolicy = $policy;
        }

        return $this;
    }

    public function logger(LoggerInterface $logger): self
    {
        $this->logger = $logger;

        return $this;
    }

    public function withMetrics(\Order\KafkaMessaging\Contracts\ConsumerMetricsInterface $metrics): self
    {
        $this->metrics = $metrics;

        return $this;
    }

    /**
     * @param callable(ConsumedMessage): void $callback
     */
    public function before(callable $callback): self
    {
        $this->beforeCallbacks[] = $callback;

        return $this;
    }

    /**
     * @param callable(ConsumedMessage, ProcessOutcome): void $callback
     */
    public function after(callable $callback): self
    {
        $this->afterCallbacks[] = $callback;

        return $this;
    }

    private bool $shouldStop = false;
    private bool $honorRetryDelays = false;

    /** @var callable(int): void */
    private $sleeper = null;

    /** @var callable(): int */
    private $clock = null;

    /**
     * Retry-daemon mode: a message carrying x-retry-not-before in the future
     * is not processed before that time.
     *
     * With a PausableConsumerDriverInterface driver (RdKafkaConsumerDriver)
     * the message is held in memory and only its partition is paused; polling
     * goes on, so the other partitions keep flowing and the consumer stays in
     * its group. Sleeping instead blocked every partition, and a delay longer
     * than max.poll.interval.ms (the 600 s round) got the consumer evicted
     * ("Unknown member" on the next commit) and the pod restarted.
     *
     * Other drivers keep the old behaviour: sleep until eligible ($sleeper).
     *
     * @param (callable(int): void)|null $sleeper
     * @param (callable(): int)|null $clock unix seconds, injectable for tests
     */
    public function honorRetryDelays(?callable $sleeper = null, ?callable $clock = null): self
    {
        $this->honorRetryDelays = true;
        $this->sleeper = $sleeper;
        $this->clock = $clock;

        return $this;
    }

    /**
     * Graceful shutdown — service daemons wire this to SIGTERM/SIGINT
     * (pcntl_async_signals(true) + pcntl_signal(SIGTERM, fn () => $c->stop())).
     */
    public function stop(): void
    {
        $this->shouldStop = true;
    }

    /**
     * Poll and process. With $exitOnIdle=true (default, batch/test mode) the
     * loop ends on the first empty poll; with false it keeps polling until
     * stop() — the long-running daemon the migration plan describes.
     * Returns per-outcome counts.
     *
     * Commit policy: every outcome commits EXCEPT EscalationFailed — there the
     * message survives only behind its offset, so the loop stops without
     * committing and Kafka redelivers (idempotency skips the processed prefix).
     * A commit refused because the group rebalanced (StaleCommitException) is
     * logged and the loop goes on; the partition's owner gets the message again.
     *
     * @return array<string, int>
     */
    public function run(?int $maxMessages = null, int $pollTimeoutMs = 1000, bool $exitOnIdle = true): array
    {
        if ($this->driver === null) {
            throw new \LogicException('No consumer driver configured — call driver() first.');
        }
        if ($this->topics === []) {
            throw new \LogicException('No topics to subscribe to — call subscribe() first.');
        }

        $processor = new MessageProcessor(
            consumerGroup: $this->group,
            idempotency: $this->idempotency,
            escalationProducer: $this->escalationProducer,
            retryPolicy: $this->retryPolicy,
            logger: $this->logger,
        );
        foreach ($this->middleware as $middleware) {
            $processor->middleware($middleware);
        }
        foreach ($this->handlers as $eventType => $handler) {
            $processor->onEvent($eventType, $handler);
        }

        $this->driver->subscribe($this->group, $this->topics);

        $pausable = $this->honorRetryDelays && $this->driver instanceof PausableConsumerDriverInterface;

        // Messages held back by their x-retry-not-before, per paused
        // partition, in the order they were polled.
        /** @var array<string, list<ConsumedMessage>> $parked */
        $parked = [];

        $counts = [];
        $processed = 0;

        while (!$this->shouldStop && ($maxMessages === null || $processed < $maxMessages)) {
            if ($parked !== []) {
                $result = $this->releaseParked($parked, $processor, $counts, $processed, $maxMessages);
                if ($result === false) {
                    break;
                }
                if ($maxMessages !== null && $processed >= $maxMessages) {
                    break;
                }
            }

            $message = $this->driver->poll($pollTimeoutMs);
            if ($message === null) {
                // A parked message is still owed: keep polling (the poll
                // timeout is the wait) even in exit-on-idle mode.
                if ($exitOnIdle && $parked === []) {
                    break;
                }
                continue;
            }

            if ($pausable) {
                $key = $this->partitionKey($message);
                if (isset($parked[$key]) || $this->notBefore($message) > $this->now()) {
                    // Hold it and stop fetching its partition; the rest of
                    // the assignment keeps flowing. Anything polled from a
                    // partition that is already parked queues behind it, so
                    // the partition's order is kept.
                    if (!isset($parked[$key])) {
                        /** @var PausableConsumerDriverInterface $driver */
                        $driver = $this->driver;
                        $driver->pause($message->topic, $message->partition);
                    }
                    $parked[$key][] = $message;
                    continue;
                }
            } elseif ($this->honorRetryDelays) {
                $remaining = $this->notBefore($message) - $this->now();
                if ($remaining > 0) {
                    ($this->sleeper ?? static fn (int $s) => sleep($s))($remaining);
                }
                if ($this->shouldStop) {
                    // Interrupted mid-park (SIGTERM breaks sleep with
                    // pcntl_async_signals): leave WITHOUT processing or
                    // committing — redelivery re-parks it.
                    break;
                }
            }

            if (!$this->processAndCommit($processor, $message, $counts, $processed)) {
                break;
            }
        }

        return $counts;
    }

    /**
     * Process the parked messages that became eligible, oldest first per
     * partition, and resume a partition once its queue is empty. Returns
     * false when the loop must stop (EscalationFailed).
     *
     * @param array<string, list<ConsumedMessage>> $parked
     * @param array<string, int> $counts
     */
    private function releaseParked(
        array &$parked,
        MessageProcessor $processor,
        array &$counts,
        int &$processed,
        ?int $maxMessages,
    ): bool {
        /** @var PausableConsumerDriverInterface $driver */
        $driver = $this->driver;

        foreach ($parked as $key => $queue) {
            $head = $queue[0];

            if (!$driver->isAssigned($head->topic, $head->partition)) {
                // Rebalanced away while parked: the new owner redelivers from
                // the committed offset, so drop these uncommitted.
                unset($parked[$key]);
                continue;
            }

            while ($queue !== [] && $this->notBefore($queue[0]) <= $this->now()) {
                if ($this->shouldStop || ($maxMessages !== null && $processed >= $maxMessages)) {
                    $parked[$key] = $queue;

                    return true;
                }

                $message = array_shift($queue);
                if (!$this->processAndCommit($processor, $message, $counts, $processed)) {
                    $parked[$key] = $queue;

                    return false;
                }
            }

            if ($queue === []) {
                unset($parked[$key]);
                $driver->resume($head->topic, $head->partition);
            } else {
                $parked[$key] = $queue;
            }
        }

        return true;
    }

    /**
     * @param array<string, int> $counts
     */
    private function processAndCommit(
        MessageProcessor $processor,
        ConsumedMessage $message,
        array &$counts,
        int &$processed,
    ): bool {
        $this->fire($this->beforeCallbacks, [$message]);
        $this->observe(fn () => $this->metrics?->beforeProcess($this->group, $message));

        $startedAt = microtime(true);
        $outcome = $processor->process($message);
        $durationMs = (microtime(true) - $startedAt) * 1000;

        $this->observe(fn () => $this->metrics?->afterProcess($this->group, $message, $outcome, $durationMs));
        $this->fire($this->afterCallbacks, [$message, $outcome]);

        $counts[$outcome->value] = ($counts[$outcome->value] ?? 0) + 1;
        $processed++;

        if (!$outcome->isCommittable()) {
            // Do not advance past a message that exists nowhere else —
            // stop the loop and let redelivery re-drive it.
            return false;
        }

        try {
            $this->driver?->commit($message);
        } catch (StaleCommitException $e) {
            // The group rebalanced while the message was being handled. Keep
            // polling: exiting would leave the group, which triggers another
            // rebalance and takes the next consumer down the same way.
            $this->logger->warning('Kafka offset not committed — group rebalanced, message will be redelivered', ['data' => [
                'group' => $this->group,
                'topic' => $message->topic,
                'partition' => $message->partition,
                'offset' => $message->offset,
                'error' => $e->getMessage(),
            ]]);
        }

        return true;
    }

    private function notBefore(ConsumedMessage $message): int
    {
        return (int) ($message->headers[MessageProcessor::HEADER_RETRY_NOT_BEFORE] ?? 0);
    }

    private function now(): int
    {
        return $this->clock !== null ? (int) ($this->clock)() : time();
    }

    private function partitionKey(ConsumedMessage $message): string
    {
        return $message->topic . '#' . $message->partition;
    }

    /**
     * Observation must never break consumption — a failing metrics backend or
     * callback is logged and swallowed.
     *
     * @param list<callable> $callbacks
     * @param list<mixed> $args
     */
    private function fire(array $callbacks, array $args): void
    {
        foreach ($callbacks as $callback) {
            $this->observe(static fn () => $callback(...$args));
        }
    }

    private function observe(callable $fn): void
    {
        try {
            $fn();
        } catch (\Throwable $e) {
            $this->logger->warning('Kafka observation hook failed (ignored)', ['data' => [
                'group' => $this->group,
                'error' => $e->getMessage(),
            ]]);
        }
    }
}
