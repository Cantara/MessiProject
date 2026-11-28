package no.cantara.messi.avro;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.protos.MessiOrdering;
import no.cantara.messi.protos.MessiProvider;
import no.cantara.messi.protos.MessiSource;
import no.cantara.messi.protos.MessiUlid;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kim Christian Gaarder's record: the whole {@link MessiMessage} as nested Avro records, one per message. Optional
 * fields stay absent when the message does not have them.
 */
final class AvroMessageSchema {

    private static final Schema ULID = SchemaBuilder.record("MessiUlid").fields()
            .name("msb").type().longType().longDefault(0L)
            .name("lsb").type().longType().longDefault(0L)
            .endRecord();

    private static final Schema TIMESTAMP = SchemaBuilder.record("Timestamp").fields()
            .name("seconds").type().longType().longDefault(0L)
            .name("nanos").type().intType().intDefault(0)
            .endRecord();

    private static final Schema PROVIDER = SchemaBuilder.record("MessiProvider").fields()
            .name("publishedTimestamp").type().nullable().longType().noDefault()
            .name("shardId").type().nullable().stringType().noDefault()
            .name("sequenceNumber").type().nullable().stringType().noDefault()
            .name("technology").type().nullable().stringType().noDefault()
            .endRecord();

    private static final Schema SOURCE = SchemaBuilder.record("MessiSource").fields()
            .name("clientSourceId").type().stringType().noDefault()
            .endRecord();

    private static final Schema ORDERING = SchemaBuilder.record("MessiOrdering").fields()
            .name("group").type().stringType().noDefault()
            .name("sequenceNumber").type().longType().longDefault(0L)
            .endRecord();

    static final Schema SCHEMA = SchemaBuilder.record("MessiMessage").fields()
            .name("ulid").type(ULID).noDefault()
            .name("externalId").type().stringType().noDefault()
            .name("partitionKey").type().optional().stringType()
            .name("attributes").type().map().values().stringType().noDefault()
            .name("data").type().map().values().bytesType().noDefault()
            .name("source").type().optional().type(SOURCE)
            .name("provider").type().optional().type(PROVIDER)
            .name("ordering").type().optional().type(ORDERING)
            .name("timestamp").type().optional().type(TIMESTAMP)
            .name("firstProvider").type().optional().type(PROVIDER)
            .endRecord();

    private AvroMessageSchema() {
    }

    static GenericRecord toRecord(MessiMessage message) {
        GenericRecord record = new GenericData.Record(SCHEMA);
        GenericRecord ulid = new GenericData.Record(ULID);
        ulid.put("msb", message.getUlid().getMsb());
        ulid.put("lsb", message.getUlid().getLsb());
        record.put("ulid", ulid);
        record.put("externalId", message.getExternalId());
        if (message.hasPartitionKey()) {
            record.put("partitionKey", message.getPartitionKey());
        }
        record.put("attributes", new LinkedHashMap<>(message.getAttributesMap()));
        Map<String, ByteBuffer> data = new LinkedHashMap<>();
        message.getDataMap().forEach((key, value) -> data.put(key, value.asReadOnlyByteBuffer()));
        record.put("data", data);
        if (message.hasSource()) {
            GenericRecord source = new GenericData.Record(SOURCE);
            source.put("clientSourceId", message.getSource().getClientSourceId());
            record.put("source", source);
        }
        if (message.hasProvider()) {
            record.put("provider", toRecord(message.getProvider()));
        }
        if (message.hasOrdering()) {
            GenericRecord ordering = new GenericData.Record(ORDERING);
            ordering.put("group", message.getOrdering().getGroup());
            ordering.put("sequenceNumber", message.getOrdering().getSequenceNumber());
            record.put("ordering", ordering);
        }
        if (message.hasTimestamp()) {
            GenericRecord timestamp = new GenericData.Record(TIMESTAMP);
            timestamp.put("seconds", message.getTimestamp().getSeconds());
            timestamp.put("nanos", message.getTimestamp().getNanos());
            record.put("timestamp", timestamp);
        }
        if (message.hasFirstProvider()) {
            record.put("firstProvider", toRecord(message.getFirstProvider()));
        }
        return record;
    }

    private static GenericRecord toRecord(MessiProvider provider) {
        GenericRecord record = new GenericData.Record(PROVIDER);
        record.put("publishedTimestamp", provider.hasPublishedTimestamp() ? provider.getPublishedTimestamp() : null);
        record.put("shardId", provider.hasShardId() ? provider.getShardId() : null);
        record.put("sequenceNumber", provider.hasSequenceNumber() ? provider.getSequenceNumber() : null);
        record.put("technology", provider.hasTechnology() ? provider.getTechnology() : null);
        return record;
    }

    static MessiMessage toMessage(GenericRecord record) {
        MessiMessage.Builder message = MessiMessage.newBuilder();
        GenericRecord ulid = (GenericRecord) record.get("ulid");
        message.setUlid(MessiUlid.newBuilder().setMsb((Long) ulid.get("msb")).setLsb((Long) ulid.get("lsb")));
        message.setExternalId(record.get("externalId").toString());
        if (record.get("partitionKey") != null) {
            message.setPartitionKey(record.get("partitionKey").toString());
        }
        ((Map<?, ?>) record.get("attributes")).forEach((key, value) -> message.putAttributes(key.toString(), value.toString()));
        ((Map<?, ?>) record.get("data")).forEach((key, value) ->
                message.putData(key.toString(), ByteString.copyFrom(((ByteBuffer) value).duplicate())));
        GenericRecord source = (GenericRecord) record.get("source");
        if (source != null) {
            message.setSource(MessiSource.newBuilder().setClientSourceId(source.get("clientSourceId").toString()));
        }
        GenericRecord provider = (GenericRecord) record.get("provider");
        if (provider != null) {
            message.setProvider(toProvider(provider));
        }
        GenericRecord ordering = (GenericRecord) record.get("ordering");
        if (ordering != null) {
            message.setOrdering(MessiOrdering.newBuilder()
                    .setGroup(ordering.get("group").toString())
                    .setSequenceNumber((Long) ordering.get("sequenceNumber")));
        }
        GenericRecord timestamp = (GenericRecord) record.get("timestamp");
        if (timestamp != null) {
            message.setTimestamp(Timestamp.newBuilder()
                    .setSeconds((Long) timestamp.get("seconds"))
                    .setNanos((Integer) timestamp.get("nanos")));
        }
        GenericRecord firstProvider = (GenericRecord) record.get("firstProvider");
        if (firstProvider != null) {
            message.setFirstProvider(toProvider(firstProvider));
        }
        return message.build();
    }

    private static MessiProvider toProvider(GenericRecord record) {
        MessiProvider.Builder provider = MessiProvider.newBuilder();
        if (record.get("publishedTimestamp") != null) {
            provider.setPublishedTimestamp((Long) record.get("publishedTimestamp"));
        }
        if (record.get("shardId") != null) {
            provider.setShardId(record.get("shardId").toString());
        }
        if (record.get("sequenceNumber") != null) {
            provider.setSequenceNumber(record.get("sequenceNumber").toString());
        }
        if (record.get("technology") != null) {
            provider.setTechnology(record.get("technology").toString());
        }
        return provider.build();
    }
}
