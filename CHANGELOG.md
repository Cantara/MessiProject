# Changelog

## 1.1.0 (not released)

### Added

- Shards on the filesystem, S3 and Cloud Storage providers: `shard.count`, routing by partition key, one writer per
  shard.
- `MessiTopicCheckpoint`: the checkpoints of a topic's shards as one string.
- SQS FIFO queues (`queue.fifo`).

Topics written by 1.0 are read and written as before, with one shard.

## 1.0.0 (not released)

The modules, which lived in six repositories, are one project with one version. See
[migrating from 0.12](docs/migration-0.12-to-1.0.md).

### Added

- A written [contract](docs/contract.md) and `messi-tck`, which every provider passes.
- `messi-avro`, a new stream engine with crash recovery and a single-writer check.
- `messi-bom`.
- Endpoint settings for emulators, and the default AWS and Google credential chains.

### Changed

- Java 17.
- `memory` is rewritten as the reference provider.
- The filesystem, S3 and GCS providers are rebuilt on `messi-avro`. S3 and GCS could not be used before.
- The SQS and Kinesis providers are rewritten. Kinesis has one stream per topic and fixed shards `0`..`N-1` that
  stay through resharding.

### Removed

- The deprecated API, and the SQS and Kinesis simulators.
