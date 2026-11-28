# Messi

Messaging and streaming for Java: one API over memory, local files, Amazon S3, Google Cloud Storage, Amazon SQS and
Amazon Kinesis. Messi is the successor of [rawdata-client](https://github.com/descoped/rawdata-client-project). It
was started by Kim Christian Gaarder at Cantara.

Java 17 or later. Version 1.0.0 is **not released yet**.

## Modules

| Module | Artifact (`no.cantara.messi`) | What it is |
|---|---|---|
| [MessiSDK](MessiSDK) | `messi-sdk` | the API, the message, the `memory` and `discard` providers |
| [MessiTCK](MessiTCK) | `messi-tck` | the tests every provider passes |
| [MessiAvro](MessiAvro) | `messi-avro` | the Avro stream engine under the file and object store providers |
| [MessiFilesystemProvider](MessiFilesystemProvider) | `messi-filesystem-provider` | streams in a folder |
| [MessiS3Provider](MessiS3Provider) | `messi-s3-provider` | streams in an S3 bucket |
| [MessiGCSProvider](MessiGCSProvider) | `messi-gcs-provider` | streams in a Cloud Storage bucket |
| [MessiSQSProvider](MessiSQSProvider) | `messi-sqs-provider` | queues in SQS |
| [MessiKinesisProvider](MessiKinesisProvider) | `messi-kinesis-provider` | streams in Kinesis |
| MessiBOM | `messi-bom` | one version for all of the above |

## Use

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>no.cantara.messi</groupId>
            <artifactId>messi-bom</artifactId>
            <version>1.0.0</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>no.cantara.messi</groupId>
        <artifactId>messi-filesystem-provider</artifactId>
    </dependency>
</dependencies>
```

A provider is chosen by its alias:

```java
ApplicationProperties configuration = ApplicationProperties.builder().values()
        .put("filesystem.storage-folder", "/var/messi/store")
        .put("local-temp-folder", "/var/messi/temp")
        .end().build();

try (MessiClient client = ProviderLoader.configure(configuration, "filesystem", MessiClientFactory.class)) {
    MessiTopic topic = client.topicOf("orders");

    try (MessiProducer producer = topic.producer()) {
        producer.publish(MessiMessage.newBuilder()
                .setExternalId("order-1")
                .putData("payload", ByteString.copyFromUtf8("hello"))
                .build());
    } // a file provider makes messages visible to consumers at the latest when the producer closes

    MessiShard shard = topic.shardOf(topic.firstShard());
    try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
        MessiMessage message = consumer.receive(5, TimeUnit.SECONDS);
        String checkpoint = consumer.currentPosition().checkpoint(); // keep it; resume with cursorOfCheckpoint
    }
}
```

A topic can have several shards; messages with the same partition key stay in order on one of them. Read each shard
with its own consumer, and keep their positions together in a `MessiTopicCheckpoint`:

```java
MessiTopicCheckpoint checkpoint = MessiTopicCheckpoint.parse(stored); // or MessiTopicCheckpoint.empty()
for (String shardId : topic.shards()) {
    MessiShard shard = topic.shardOf(shardId);
    try (MessiStreamingConsumer consumer = shard.streamingConsumer(checkpoint.cursorFor(shard))) {
        for (MessiMessage message; (message = consumer.receive(1, TimeUnit.SECONDS)) != null; ) {
            // process it
        }
        checkpoint = checkpoint.with(shardId, consumer.currentPosition());
    }
}
stored = checkpoint.checkpoint();
```

A queue (`sqs`, `memory`) is consumed with acknowledgements instead of positions:

```java
try (MessiQueuingConsumer consumer = shard.queuingConsumer()) {
    MessiQueuingMessageHandle handle = consumer.receive(5, TimeUnit.SECONDS);
    if (handle != null) {
        handle.message(); // process it
        handle.ack();     // or it is delivered again
    }
}
```

On the module path, the application declares `uses no.cantara.messi.api.MessiClientFactory;`. The GCS provider works
on the class path only: Google's libraries share packages between jars, which the module system does not accept.

## Documentation

- [The contract](docs/contract.md): what every provider does
- [Providers](docs/providers.md): what each one supports, its configuration and its limits
- [Migrating from 0.12](docs/migration-0.12-to-1.0.md)
- [Changelog](CHANGELOG.md)

## Build

```bash
./mvnw verify
```

JDK 17 or later and Docker. The provider tests run against LocalStack and fake-gcs-server in containers; without
Docker they are skipped, except in CI, where they must run.
