package no.cantara.messi.tck;

import com.google.protobuf.ByteString;
import no.cantara.messi.api.MessiClient;
import no.cantara.messi.api.MessiProducer;
import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.api.MessiTopic;
import no.cantara.messi.protos.MessiMessage;
import org.testng.IHookCallBack;
import org.testng.IHookable;
import org.testng.ITestResult;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.testng.Assert.assertNotNull;

/**
 * The base of the Messi technology compatibility kit. A provider extends the TCK classes and says how to create a
 * client and what it supports. Every test uses topics of its own, so that a shared backend does not make tests
 * interfere.
 */
public abstract class AbstractMessiTck implements IHookable {

    protected MessiClient client;
    protected MessiTopic topic;
    protected MessiShard shard;

    /**
     * @return a new client of the provider under test
     */
    protected abstract MessiClient createClient();

    protected abstract Set<Capability> capabilities();

    /**
     * Open defects: test method name to the id of the defect that makes it fail. They are skipped, not hidden.
     */
    protected Map<String, String> knownDefects() {
        return Map.of();
    }

    /**
     * How long a test waits for something that should happen.
     */
    protected Duration patience() {
        return Duration.ofSeconds(10);
    }

    /**
     * How long a test waits to see that nothing happens.
     */
    protected Duration silence() {
        return Duration.ofMillis(500);
    }

    @BeforeMethod(alwaysRun = true)
    public void createTckClient() {
        client = createClient();
        topic = client.topicOf(newTopicName());
        shard = topic.shardOf(topic.firstShard());
    }

    @AfterMethod(alwaysRun = true)
    public void closeTckClient() {
        if (client != null) {
            client.close();
        }
    }

    @Override
    public void run(IHookCallBack callBack, ITestResult testResult) {
        String method = testResult.getMethod().getMethodName();
        String defect = knownDefects().get(method);
        if (defect != null) {
            testResult.setStatus(ITestResult.SKIP);
            testResult.setThrowable(new SkipException("Known defect " + defect));
            return;
        }
        Requires requires = testResult.getMethod().getConstructorOrMethod().getMethod().getAnnotation(Requires.class);
        if (requires != null) {
            Set<Capability> missing = EnumSet.copyOf(List.of(requires.value()));
            missing.removeAll(capabilities());
            if (!missing.isEmpty()) {
                testResult.setStatus(ITestResult.SKIP);
                testResult.setThrowable(new SkipException("Not supported by the provider: " + missing));
                return;
            }
        }
        callBack.runTestMethod(testResult);
    }

    protected boolean has(Capability capability) {
        return capabilities().contains(capability);
    }

    protected static String newTopicName() {
        return "tck-" + UUID.randomUUID().toString().substring(0, 13);
    }

    protected static MessiMessage message(String externalId) {
        return MessiMessage.newBuilder()
                .setExternalId(externalId)
                .putData("payload", ByteString.copyFromUtf8("data of " + externalId))
                .build();
    }

    protected static MessiMessage[] messages(String... externalIds) {
        MessiMessage[] messages = new MessiMessage[externalIds.length];
        for (int i = 0; i < externalIds.length; i++) {
            messages[i] = message(externalIds[i]);
        }
        return messages;
    }

    /**
     * Publish with a producer of its own, and close it.
     */
    protected void publish(String... externalIds) {
        publish(messages(externalIds));
    }

    protected void publish(MessiMessage... messages) {
        try (MessiProducer producer = topic.producer()) {
            producer.publish(messages);
        }
    }

    protected MessiMessage receive(MessiStreamingConsumer consumer) throws InterruptedException {
        MessiMessage message = consumer.receive((int) patience().toMillis(), TimeUnit.MILLISECONDS);
        assertNotNull(message, "no message within " + patience());
        return message;
    }

    protected List<MessiMessage> receive(MessiStreamingConsumer consumer, int count) throws InterruptedException {
        List<MessiMessage> received = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            received.add(receive(consumer));
        }
        return received;
    }

    protected MessiMessage receiveNothing(MessiStreamingConsumer consumer) throws InterruptedException {
        return consumer.receive((int) silence().toMillis(), TimeUnit.MILLISECONDS);
    }

    protected static List<String> externalIds(List<MessiMessage> messages) {
        return messages.stream().map(MessiMessage::getExternalId).collect(Collectors.toList());
    }
}
