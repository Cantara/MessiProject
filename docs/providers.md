# Providers

What each provider supports, its configuration and its limits. The behaviour they share is [the contract](contract.md).

| | memory | filesystem, s3, gcs | sqs | kinesis |
|---|---|---|---|---|
| Streaming consumers | yes | yes | no | yes |
| Queuing consumers | yes | no | yes | no |
| Messages are kept | for the client's life | until you delete them | until acked or expired | for the stream's retention |
| Topic metadata | yes | yes | no | no |
| Last message | yes | yes | no | no |
| Compare cursors | yes | yes | no | within one Kinesis shard |
| External id, time and sequence cursors | yes | yes | no | yes |
| `seek(time)` goes by | the ULID | the ULID | no | arrival at Kinesis |
| `shards()` | `0`..`N-1` | `0`..`N-1` | `null` | `0`..`N-1` |
| Order | per shard | per shard | none; per message group on FIFO | per partition key |

`discard` accepts messages and keeps none.

Every provider also takes `ulid.future.tolerance.ms` (default 30000; `memory` calls it
`memory.ulid.future.tolerance.ms`).

None of the cloud providers has yet been run against the real cloud service: they are tested against emulators.

## memory

| Key | Default | |
|---|---|---|
| `memory.shard.count` | 1 | |
| `memory.queue.visibility.timeout.ms` | 30000 | |

## The Avro stream providers: filesystem, s3, gcs

They share one engine, [messi-avro](../MessiAvro).

**Layout.** `<topic>/shards/<shard>/segments/<number>.avro`, `<topic>/metadata/<key>` and `<topic>/shard-count`.
Segments are numbered without gaps and never changed.

**Shards (since 1.1).** A topic is created, by its first producer, with `shard.count` shards, and keeps that number.
A message goes to the shard of its partition key ([the contract](contract.md#shards)). Give readers the same
`shard.count` as writers, or create the topic with a producer first: until it exists, a reader reports its own
setting. A call whose messages span shards is stored shard by shard and can end in `MessiPartialPublishException`.
Topics written by 1.0 have one shard. A 1.0 client knows only shard `0`, so upgrade every writer and reader before
creating a topic with more.

**When a message is visible.** Publishing writes to a window file in `local-temp-folder`. Consumers see the messages
when the window is uploaded: when it is `avro-file.max.seconds` old, `avro-file.max.bytes` large, or the producer
closes.

**What a `publish` that returned survives.**

| Failure | Messages not yet uploaded |
|---|---|
| The process dies | kept: the next writer with the same `local-temp-folder` uploads them |
| The machine dies | lost from the last `avro-file.sync.interval` bytes on |
| `local-temp-folder` is lost (for example a container is replaced) | lost |

Keep `local-temp-folder` on disk that outlives the process, one folder per store.

**One writer per shard.** Several producers of one client share a writer. A second process that writes the same shard
gets `MessiWriterConflictException`; no message is overwritten. In a topic with several shards a writer takes a shard
when it first publishes to it, so processes that publish different keys can share a topic. Each process needs its own
`local-temp-folder`.

**Damaged windows.** A starting writer uploads what a crash left in `local-temp-folder`. A window it cannot read (a
damaged file, or a codec whose library is not on the class path) is kept, and the writer does not start until the
cause is fixed or the file is moved away.

| Key | Default | |
|---|---|---|
| `local-temp-folder` | required | |
| `shard.count` | 1 | shards of a topic this client creates, at most 1024 |
| `avro-file.max.seconds` | 60 | upload a window this old |
| `avro-file.max.bytes` | 67108864 | or this large |
| `avro-file.sync.interval` | 524288 | force the window to disk this often |
| `avro-file.max.pending-uploads` | 4 | publishing waits beyond this |
| `avro-file.upload.attempts` | 3 | |
| `avro-file.close-timeout-seconds` | 30 | how long closing waits for uploads |
| `avro-file.codec` | none | for example `deflate` |
| `poll-interval.ms` | 1000 | how often a waiting consumer looks for a new segment |

### filesystem

| Key | Default | |
|---|---|---|
| `filesystem.storage-folder` | required | |

The folder's filesystem must support atomic creation of a new file (hard links).

### s3

| Key | Default | |
|---|---|---|
| `s3.bucket-name` | required | |
| `s3.key-prefix` | none | |
| `s3.region` | the AWS default chain | |
| `s3.credential-provider` | `default` | or `static` |
| `s3.access-key-id`, `s3.secret-access-key` | | for `static` |
| `s3.endpoint` | | an emulator or compatible store; path-style |

Permissions: `s3:ListBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`. The store must support conditional
writes (`If-None-Match: *`): the engine depends on it to refuse a second writer.

### gcs

| Key | Default | |
|---|---|---|
| `gcs.bucket-name` | required | |
| `gcs.key-prefix` | none | |
| `gcs.credential-provider` | `default` | Application Default Credentials; or `service-account`, `compute-engine`, `none` |
| `gcs.service-account.key-file` | | for `service-account` |
| `gcs.project-id` | | |
| `gcs.endpoint` | | an emulator |

Permissions: `storage.objects.list`, `.get`, `.create`, `.delete`. Class path only (see the [README](../README.md)).

## sqs

A topic is one queue, `queue.prefix` + topic. No positions: no cursors, no streaming, no metadata. Delivery is at
least once and in no promised order. A message is at most 1 MiB in its JSON form.

**FIFO queues (since 1.1).** With `queue.fifo=true` a topic is the queue `queue.prefix` + topic + `.fifo`. The message
group is `ordering.group` of the message, else its partition key, else one group for all the rest; a name SQS does not
take is replaced by its digest. SQS delivers each group in order and holds a group back while one of its messages is
unacked. Publishing the same message again still stores it again. `publish.order=batched` sends faster, but a refused
message can then arrive after a later one of its group.

| Key | Default | |
|---|---|---|
| `region` | the AWS default chain | |
| `credentials.keyid`, `credentials.secret` | the AWS default chain | both or neither |
| `sqs.endpoint` | | an emulator |
| `queue.prefix` | empty | |
| `queue.autocreate` | false | |
| `queue.fifo` | false | |
| `publish.order` | `strict` | FIFO only; or `batched` |
| `queue.visibility-timeout-seconds` | 30 | of a created queue |
| `queue.max-receive-count` | 5 | of a created queue; 0 for no dead-letter queue |
| `queue.dead-letter.suffix` | `-dlq` | |
| `queue.long-poll-seconds` | 4 | 1 to 20 |
| `publish.attempts` | 5 | |
| `publish.backoff.ms` | 100 | doubled each time |
| `max.connections` | 500 | each consumer that waits for a message holds one |

`close()` waits for the long polls under way, at most `queue.long-poll-seconds`.

A received body that is not a Messi message is not delivered and not deleted; the queue's redrive policy moves it to
the dead-letter queue. A queue you create yourself should have one.

Permissions: `sqs:GetQueueUrl`, `sqs:SendMessage`, `sqs:ReceiveMessage`, `sqs:DeleteMessage`,
`sqs:ChangeMessageVisibility`; with autocreate also `sqs:CreateQueue` and `sqs:GetQueueAttributes`.

## kinesis

A topic is one data stream, `stream.prefix` + topic.

**Shards.** A topic is created with `stream.shardcount` Messi shards, `0`..`N-1`, and as many Kinesis shards. The number
is kept with the stream in the tag `messi.shards`; a stream without the tag, such as one you made yourself, has one
Messi shard (add the tag before anything is published to give it more). Never change the tag of a stream in use.
A message goes to the shard of its partition key, as on the other providers: the producer gives Kinesis a hash key
inside that shard's part of the hash key space. So you may split and merge the stream as you like; the Messi shards
stay, each read from the Kinesis shards that cover its part. After a split or merge a Kinesis shard is read when those
before it are done, so order holds per partition key. Closed Kinesis shards that pass the retention are skipped.

**Cursors.** A checkpoint holds a position for each Kinesis shard being read. Keep `currentPosition()` to resume: the
cursor of a message says nothing about the Kinesis shards beside its own, and starts them at the time it arrived. A
cursor at a ULID starts looking one minute before the ULID's time. Time positions compare your clock with the
service's, so keep clocks synchronised. `provider.sequenceNumber` of a message is `<Kinesis shard>:<number>`;
`providerSequenceNumber` also takes a bare number, and refuses it where it could belong to several Kinesis shards. There is no last message; `cursorAfterLastMessage()` is "from now".

**Publishing.** A request holds one message per partition key, so that a retry cannot reorder a key. With
`publish.order=batched` it holds as many as fit: faster with few keys, but a refused record can then arrive after a
later one of its key. A record, data and key together, is at most 1 MiB. A lost answer can make a message arrive
twice.

**Records that are not Messi messages** are skipped, logged and counted
(`KinesisMessiStreamingConsumer.skippedRecords()`).

| Key | Default | |
|---|---|---|
| `region` | the AWS default chain | |
| `credentials.keyid`, `credentials.secret` | the AWS default chain | both or neither |
| `kinesis.endpoint` | | an emulator |
| `stream.prefix` | empty | |
| `stream.autocreate` | false | |
| `stream.shardcount` | 1 | Messi and Kinesis shards of a created stream, at most 1024 |
| `poll-interval` | 1000 | milliseconds between reads when caught up |
| `publish.order` | `strict` | or `batched` |
| `publish.attempts` | 10 | |
| `publish.backoff.ms` | 100 | doubled each time, at most 5 s |

Permissions: `kinesis:DescribeStreamSummary`, `kinesis:ListShards`, `kinesis:GetShardIterator`,
`kinesis:GetRecords`, `kinesis:PutRecords`, `kinesis:ListTagsForStream`; with autocreate also `kinesis:CreateStream`
and `kinesis:AddTagsToStream`.
