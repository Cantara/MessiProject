# The Messi contract

What every provider does. The tests in `messi-tck` check it. Where a provider cannot do something, it says so with
`UnsupportedOperationException`, and [providers.md](providers.md) lists what each one supports.

## Objects

```
MessiClient ─ topicOf(name) ─> MessiTopic ─ shardOf(id) ─> MessiShard ─┬─ streamingConsumer(cursor)
                                   │                                   └─ queuingConsumer()
                                   ├─ producer()
                                   └─ metadata()
```

- A `MessiClient` is configured once, with `ProviderLoader.configure(properties, alias, MessiClientFactory.class)`.
- `MessiTopic` and `MessiShard` are **handles**. Closing one closes what was created through it. It never deletes
  messages, and `topicOf` or `shardOf` returns a new handle afterwards.

## Threads

- Clients, topics, shards, producers and metadata clients are thread-safe.
- A consumer is used by one thread at a time. `close()` may be called from any thread.
- Actions attached to the future of `receiveAsync` may run on the consumer's own thread. Do not block there on another
  receive of the same consumer; chain with `thenCompose`.

## Close

- Closing is idempotent. Closing a parent closes every child, and `isClosed()` of each says so.
- A call on a closed object throws `MessiClosedException`.
- Closing a consumer wakes a blocked `receive` with `MessiClosedException` and fails pending futures with it.
- Closing a producer first finishes what `publishAsync` had accepted. If messages of a finished call could not be
  stored, closing throws.
- `publish` waits for the `publishAsync` calls the producer accepted before it, so it cannot overtake them.

## Interrupts and errors

- `receive` throws `InterruptedException` when interrupted while waiting.
- Calls that do not declare it restore the thread's interrupt status and throw a `MessiException`.
- Everything Messi throws about messaging extends `MessiException` (unchecked):

| Exception | When |
|---|---|
| `MessiClosedException` | the object is closed |
| `MessiPartialPublishException` | some messages of a call were stored and others not; it lists both, with their ids |
| `MessiNotCompatibleCursorException` | a cursor of another provider or shard, or one that cannot be compared |
| `MessiNoSuchExternalIdException` | an external id cursor found nothing in its time window |
| `MessiWriterConflictException` | another writer wrote the same shard; close the producer |

Wrong arguments are `IllegalArgumentException`, a null message is `NullPointerException`, and a feature the provider
does not have is `UnsupportedOperationException`.

## Messages and order

- The order of a shard is the order in which its messages were published.
- A message published without a ULID gets one that is greater than every ULID the producing client has written to
  the shard. Producers of one client therefore share one order.
- A ULID set by the caller is kept, in any order. One more than the tolerance (30 s by default) ahead of the clock is
  refused with `IllegalArgumentException`, and then nothing of the call is stored.
- Messages are **not** de-duplicated. Publishing a message twice stores it twice.
- The provider fills in `provider` (technology, publish time, shard id, sequence number where it has one) and sets
  `firstProvider` if the message has none. A message copied between providers keeps where it came from.
- The external id is free text. No provider uses it in a file or object name.
- `ordering` (group and sequence number) is carried as it is. Only SQS FIFO queues act on it.

## Shards

- `topic.shards()` returns the shard ids, or `null` if the provider does not expose shards. `topic.firstShard()` can
  always be passed to `shardOf`; an unknown id is an `IllegalArgumentException`.
- A message goes to the shard of its partition key. Providers that choose the shard themselves use
  `MessiShardRouter`: the first 8 bytes of the MD5 of the key, unsigned, modulo the shard count; a message without a
  key goes to shard `0`. Kinesis routes the same way and gives AWS a hash key inside
  the shard's own part of the hash key space, so a topic's shards stay the same when its stream is split and merged.
- Order holds per shard, not across shards.
- A checkpoint of one shard is refused on another.
- The number of shards of a topic is fixed when it is created.
- A consumer reads one shard. `MessiTopicCheckpoint` holds the checkpoint of each shard of a topic as one string.

## Streaming consumers

- A consumer reads one shard from a cursor, in order. Delivery is at least once.
- `receive` returns `null` when nothing arrives in time. `receiveAsync` never completes with `null`; cancelling its
  future leaves the message unread.
- `currentPosition()` is a cursor just after the last message received (or at the start), and can always be
  checkpointed.

## Cursors and checkpoints

- A cursor belongs to one provider and one shard.
- `cursorAt(m)` reads `m` first; `cursorAfter(m)` reads what follows it. `inclusive(false)` is the default of the
  builder.
- A cursor at a ULID starts at the first message that has it; if none has it, at the first later one.
- `cursorHead()` means "published after the cursor is used"; `cursorAfterLastMessage()` fixes the position when it is
  called.
- A checkpoint string is opaque. A later version of the same provider reads it.

## Queuing consumers

- Delivery is at least once, in no promised order. Every message is acked after it is processed.
- A message that is not acked within the visibility timeout is delivered again.
- The consumers of a shard compete for its messages.

## Metadata

A key/value store per topic. A missing key is `null`. Values are copied in and out.
