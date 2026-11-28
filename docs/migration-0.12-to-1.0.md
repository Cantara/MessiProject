# Migrating from 0.12 to 1.0

1.0 is not a drop-in upgrade. Plan for the API changes, new configuration keys and, for stored data, a copy.

## Build

- Java 17 or later (was 11).
- All modules have one version; import `messi-bom`.

## Stored data is not compatible

| Provider | What to do |
|---|---|
| filesystem, s3, gcs | New layout and file format. 1.0 does not read 0.12 files. (The s3 and gcs providers of 0.12 could not publish, so there is nothing of theirs to move.) |
| sqs | The message form is the same kind of JSON, but upgrading with messages in flight is not tested: drain the queue first. |
| kinesis | A topic now has its own stream. A shared 0.12 stream holds all topics without telling them apart. |
| all | Checkpoints stored by 0.12 are not read. |

To move a filesystem stream, read it with 0.12 and write each `MessiMessage` to a file with `writeDelimitedTo`, then
read that file with 1.0 and publish. The two versions cannot share a class path, so use two programs. The binary form
of the message is unchanged, and ULIDs you keep are preserved.

## API

Removed (they were deprecated):

| 0.12 | 1.0 |
|---|---|
| `client.producer(topic)` | `client.topicOf(topic).producer()` |
| `client.consumer(topic, cursor)`, `MessiConsumer` | `shard.streamingConsumer(cursor)` or `shard.queuingConsumer()` |
| `SimplifiedStreamingConsumer`, `SimplifiedQueuingConsumer`, `MessiStreamingMessageHandle` | the consumers above |
| `client.cursorOf()` | `shard.cursorOf()` |
| `client.shards(topic)` | `topic.shards()` |
| `client.lastMessage(topic, shard)` | `topic.shardOf(shard).lastMessage()` |
| `client.metadata(topic)` | `topic.metadata()` |

Changed:

- The first shard is `"0"`, not `"the-only-shard"`.
- Messi's exceptions share the parent `MessiException`. New: `MessiPartialPublishException`,
  `MessiWriterConflictException`.
- The rules for closing, interrupts, threads, ULIDs and cursors are now written down: see [the contract](contract.md).
- A ULID far in the future is refused.
- The protobuf definitions are in the package `no.cantara.messi`. Java class names and the binary form are unchanged.

If you implement a provider: see `no.cantara.messi.spi` and run `messi-tck`.

## Providers and configuration

| Where | 0.12 | 1.0 |
|---|---|---|
| aliases | `sqs-simulator`, `kinesis-simulator` | removed; use `memory` in application tests |
| s3, gcs | `s3.listing.min-interval-seconds`, `gcs.listing.min-interval-seconds` | `poll-interval.ms` |
| gcs | `gcs.credential-provider` defaults to `service-account` | defaults to `default` |
| sqs | `region`, `credentials.*` required | optional; the AWS default chains |
| sqs | `provider.technology` of a message | `sqs` |
| kinesis | `stream.name` | `stream.prefix`, one stream per topic |
| kinesis | `checkpoints.folder` | removed; you keep checkpoints |
| kinesis | shard ids were Kinesis shard ids | `0`..`N-1`; N is the stream tag `messi.shards`, 1 without it |

All keys are listed in [providers.md](providers.md).
