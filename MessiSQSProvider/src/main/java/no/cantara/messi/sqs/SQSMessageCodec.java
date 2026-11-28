package no.cantara.messi.sqs;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.protos.MessiMessage;
import no.cantara.messi.spi.MessiMessages;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;

/**
 * A message travels as the protobuf JSON of the {@code MessiMessage}, with the publish time as a message attribute.
 */
final class SQSMessageCodec {

    static final String TECHNOLOGY = "sqs";
    static final String SHARD = "0";
    static final String PUBLISHED_AT = "published_at";

    private static final JsonFormat.Printer PRINTER = JsonFormat.printer().omittingInsignificantWhitespace();
    // a newer producer may send fields this version does not know
    private static final JsonFormat.Parser PARSER = JsonFormat.parser().ignoringUnknownFields();

    private SQSMessageCodec() {
    }

    static String body(MessiMessage message) {
        try {
            // SQS refuses these two characters; in JSON they can only occur inside a string, where they can be escaped
            return PRINTER.print(message).replace("\uFFFE", "\\ufffe").replace("\uFFFF", "\\uffff");
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("The message cannot be written as JSON", e);
        }
    }

    static MessageAttributeValue publishedAt(Instant instant) {
        return MessageAttributeValue.builder().dataType("String").stringValue(instant.toString()).build();
    }

    /**
     * The size SQS counts: the body, and the name, type and value of the attribute.
     */
    static int size(String body, MessageAttributeValue publishedAt) {
        return body.getBytes(StandardCharsets.UTF_8).length + PUBLISHED_AT.length()
                + publishedAt.dataType().length() + publishedAt.stringValue().length();
    }

    /**
     * @throws InvalidProtocolBufferException if the body is not a Messi message
     */
    static MessiMessage message(Message received) throws InvalidProtocolBufferException {
        MessiMessage.Builder builder = MessiMessage.newBuilder();
        PARSER.merge(received.body(), builder);
        if (!builder.hasUlid()) {
            // every Messi producer sets one; any other JSON object would otherwise pass as an empty message
            throw new InvalidProtocolBufferException("The message has no ULID");
        }
        MessiMessage message = builder.build();
        return MessiMessages.stored(message, MessiULIDUtils.toUlid(message.getUlid()), TECHNOLOGY, SHARD,
                received.messageId(), publishedTimestamp(received));
    }

    private static long publishedTimestamp(Message received) {
        MessageAttributeValue attribute = received.messageAttributes().get(PUBLISHED_AT);
        if (attribute != null) {
            try {
                return Instant.parse(attribute.stringValue()).toEpochMilli();
            } catch (DateTimeParseException e) {
                // fall back to the time SQS saw it
            }
        }
        String sent = received.attributes().get(MessageSystemAttributeName.SENT_TIMESTAMP);
        return sent == null ? 0 : Long.parseLong(sent);
    }
}
