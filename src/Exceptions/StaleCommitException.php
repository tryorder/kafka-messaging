<?php

declare(strict_types=1);

namespace Order\KafkaMessaging\Exceptions;

/**
 * The offset could not be committed because the group rebalanced after the
 * message was polled: this consumer no longer owns the partition under the
 * generation it was polled in. Not a failure of the consumer. The partition's
 * current owner starts from the last committed offset, so the message is
 * redelivered and the idempotency store skips it if it was processed.
 */
final class StaleCommitException extends \RuntimeException
{
}
