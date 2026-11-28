package no.cantara.messi.sqs;

import no.cantara.messi.api.MessiException;
import no.cantara.messi.api.MessiULIDUtils;
import no.cantara.messi.spi.MessiUlidSequence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueDoesNotExistException;

import java.util.EnumMap;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * The queue of one topic: its URL, looked up or created on first use, and the ULIDs the client gives its messages.
 */
final class SQSQueue {

    private static final Logger log = LoggerFactory.getLogger(SQSQueue.class);

    private static final Pattern QUEUE_NAME = Pattern.compile("[A-Za-z0-9_-]{1,80}");
    private static final String FIFO_SUFFIX = ".fifo";

    private final SqsClient sqs;
    private final SQSMessiSettings settings;
    private final String name;
    final MessiUlidSequence ulids;
    private String url;

    SQSQueue(SqsClient sqs, SQSMessiSettings settings, String topic) {
        this.sqs = sqs;
        this.settings = settings;
        this.name = queueName(settings.queuePrefix() + topic);
        this.ulids = new MessiUlidSequence(settings.futureToleranceMillis(), MessiULIDUtils.beginningOfTime());
    }

    String name() {
        return name;
    }

    private String queueName(String base) {
        return settings.fifo() ? base + FIFO_SUFFIX : base;
    }

    synchronized String url() {
        if (url == null) {
            requireValid(name);
            try {
                url = lookUpOrCreate();
            } catch (SdkException e) {
                throw new MessiException("No access to the SQS queue " + name + ": " + e.getMessage(), e);
            }
        }
        return url;
    }

    private void requireValid(String queueName) {
        String base = settings.fifo() ? queueName.substring(0, queueName.length() - FIFO_SUFFIX.length()) : queueName;
        if (!QUEUE_NAME.matcher(base).matches() || queueName.length() > 80) {
            throw new IllegalArgumentException("Not an SQS queue name (at most 80 letters, digits, '-' and '_'): " + queueName);
        }
    }

    private String lookUpOrCreate() {
        try {
            return sqs.getQueueUrl(request -> request.queueName(name)).queueUrl();
        } catch (QueueDoesNotExistException e) {
            if (!settings.autocreate()) {
                throw e;
            }
        }
        Map<QueueAttributeName, String> attributes = new EnumMap<>(QueueAttributeName.class);
        attributes.put(QueueAttributeName.VISIBILITY_TIMEOUT, Integer.toString(settings.visibilityTimeoutSeconds()));
        if (settings.maxReceiveCount() > 0) {
            String base = settings.fifo() ? name.substring(0, name.length() - FIFO_SUFFIX.length()) : name;
            String deadLetterName = queueName(base + settings.deadLetterSuffix());
            requireValid(deadLetterName);
            Map<QueueAttributeName, String> deadLetterAttributes = new EnumMap<>(QueueAttributeName.class);
            // keep dead letters as long as SQS can, 14 days
            deadLetterAttributes.put(QueueAttributeName.MESSAGE_RETENTION_PERIOD, "1209600");
            if (settings.fifo()) {
                deadLetterAttributes.put(QueueAttributeName.FIFO_QUEUE, "true"); // as the queue that moves to it
            }
            String deadLetterUrl = sqs.createQueue(request -> request.queueName(deadLetterName)
                    .attributes(deadLetterAttributes)).queueUrl();
            String arn = sqs.getQueueAttributes(request -> request.queueUrl(deadLetterUrl)
                            .attributeNames(QueueAttributeName.QUEUE_ARN))
                    .attributes().get(QueueAttributeName.QUEUE_ARN);
            attributes.put(QueueAttributeName.REDRIVE_POLICY, String.format(
                    "{\"deadLetterTargetArn\":\"%s\",\"maxReceiveCount\":\"%d\"}", arn, settings.maxReceiveCount()));
        }
        if (settings.fifo()) {
            attributes.put(QueueAttributeName.FIFO_QUEUE, "true");
        }
        log.info("Creating the SQS queue {}", name);
        return sqs.createQueue(request -> request.queueName(name).attributes(attributes)).queueUrl();
    }
}
