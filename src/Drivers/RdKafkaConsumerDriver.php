<?php

declare(strict_types=1);

namespace Order\KafkaMessaging\Drivers;

use Order\KafkaMessaging\BrokerConfig;
use Order\KafkaMessaging\ConsumedMessage;
use Order\KafkaMessaging\Contracts\PausableConsumerDriverInterface;
use Order\KafkaMessaging\Exceptions\StaleCommitException;

/**
 * Real broker consumer over php-rdkafka's high-level KafkaConsumer.
 *
 * enable.auto.commit=false is non-negotiable: the commit decision belongs to
 * MessageProcessor's outcome (EscalationFailed must NOT advance the offset).
 */
final class RdKafkaConsumerDriver implements PausableConsumerDriverInterface
{
    /**
     * Broker/client codes that mean "the group rebalanced since this message
     * was polled" (librdkafka rd_kafka_resp_err_t). Literal values, so the
     * class loads and is testable without ext-rdkafka.
     */
    private const STALE_COMMIT_CODES = [
        22,   // ILLEGAL_GENERATION: "Specified group generation id is not valid"
        25,   // UNKNOWN_MEMBER_ID: evicted from the group
        27,   // REBALANCE_IN_PROGRESS
        -142, // _ASSIGNMENT_LOST
    ];

    private ?\RdKafka\KafkaConsumer $consumer = null;

    /** @var \SplObjectStorage<ConsumedMessage, \RdKafka\Message> */
    private \SplObjectStorage $native;

    private readonly BrokerConfig $broker;

    /**
     * @param BrokerConfig|string $brokers a full BrokerConfig (SASL/SSL aware) or a bare broker list
     * @param array<string, string> $extraConf raw librdkafka overrides
     */
    public function __construct(
        BrokerConfig|string $brokers,
        private readonly string $offsetReset = 'earliest',
        private readonly array $extraConf = [],
    ) {
        $this->broker = is_string($brokers) ? new BrokerConfig($brokers) : $brokers;

        if (!extension_loaded('rdkafka')) {
            throw new \RuntimeException(
                'ext-rdkafka is not loaded. Install: brew install librdkafka && pecl install rdkafka'
            );
        }

        $this->native = new \SplObjectStorage();
    }

    public function subscribe(string $group, array $topics): void
    {
        $conf = new \RdKafka\Conf();
        foreach ($this->broker->toLibrdKafkaConf() as $key => $value) {
            $conf->set($key, $value);
        }
        $conf->set('group.id', $group);
        $conf->set('enable.auto.commit', 'false');
        $conf->set('auto.offset.reset', $this->offsetReset);
        foreach ($this->extraConf as $k => $v) {
            $conf->set($k, $v);
        }
        $this->revokeFromPollLoop($conf);

        $this->consumer = new \RdKafka\KafkaConsumer($conf);
        $this->consumer->subscribe($topics);
    }

    public function poll(int $timeoutMs): ?ConsumedMessage
    {
        if ($this->consumer === null) {
            throw new \LogicException('subscribe() must be called before poll().');
        }

        $message = $this->consumer->consume($timeoutMs);

        switch ($message->err) {
            case RD_KAFKA_RESP_ERR_NO_ERROR:
                break;
            case RD_KAFKA_RESP_ERR__TIMED_OUT:
            case RD_KAFKA_RESP_ERR__PARTITION_EOF:
                return null;
            default:
                // Transport-level errors are retryable by the poll loop;
                // surfacing them as null keeps the daemon alive and librdkafka
                // reconnects internally.
                return null;
        }

        /** @var array<string, string> $headers */
        $headers = [];
        foreach ($message->headers ?? [] as $name => $value) {
            $headers[(string) $name] = (string) $value;
        }

        $consumed = new ConsumedMessage(
            topic: (string) $message->topic_name,
            key: $message->key !== null ? (string) $message->key : null,
            headers: $headers,
            payload: (string) $message->payload,
            partition: $message->partition,
            offset: (int) $message->offset,
        );

        $this->native[$consumed] = $message;

        return $consumed;
    }

    public function commit(ConsumedMessage $message): void
    {
        if ($this->consumer === null) {
            throw new \LogicException('subscribe() must be called before commit().');
        }

        if (!isset($this->native[$message])) {
            return;
        }

        $native = $this->native[$message];
        unset($this->native[$message]);

        try {
            $this->consumer->commit($native);
        } catch (\RdKafka\Exception $e) {
            if (self::isStaleCommit($e->getCode())) {
                throw new StaleCommitException($e->getMessage(), $e->getCode(), $e);
            }

            throw $e;
        }
    }

    public static function isStaleCommit(int $code): bool
    {
        return in_array($code, self::STALE_COMMIT_CODES, true);
    }

    /**
     * Without a rebalance callback librdkafka gives partitions up from its
     * background thread the moment a rebalance starts, even while a handler
     * is still working on a message; the commit that follows then carries an
     * old generation and is refused. With a callback, the revocation waits
     * until the next consume() call, i.e. until the in-flight message has
     * been committed.
     *
     * Assignment is eager (range/roundrobin, the librdkafka default). For a
     * cooperative strategy set through extra conf, librdkafka keeps its own
     * handling, because assign() is not valid there.
     */
    private function revokeFromPollLoop(\RdKafka\Conf $conf): void
    {
        if (str_contains($conf->dump()['partition.assignment.strategy'] ?? '', 'cooperative')) {
            return;
        }

        $conf->setRebalanceCb(
            static function (\RdKafka\KafkaConsumer $consumer, int $err, ?array $partitions = null): void {
                $consumer->assign($err === RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS ? $partitions : null);
            }
        );
    }

    public function pause(string $topic, int $partition): void
    {
        $this->requireConsumer('pause')->pausePartitions([new \RdKafka\TopicPartition($topic, $partition)]);
    }

    public function resume(string $topic, int $partition): void
    {
        $this->requireConsumer('resume')->resumePartitions([new \RdKafka\TopicPartition($topic, $partition)]);
    }

    public function isAssigned(string $topic, int $partition): bool
    {
        foreach ($this->requireConsumer('isAssigned')->getAssignment() as $assigned) {
            if ($assigned->getTopic() === $topic && $assigned->getPartition() === $partition) {
                return true;
            }
        }

        return false;
    }

    private function requireConsumer(string $method): \RdKafka\KafkaConsumer
    {
        if ($this->consumer === null) {
            throw new \LogicException("subscribe() must be called before {$method}().");
        }

        return $this->consumer;
    }
}
