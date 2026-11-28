package no.cantara.messi.filesystem;

import no.cantara.messi.api.MessiShard;
import no.cantara.messi.api.MessiStreamingConsumer;
import no.cantara.messi.avro.AvroMessiClient;
import no.cantara.messi.protos.MessiMessage;
import org.testng.annotations.Test;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

/**
 * Kills a publishing process at random moments. Every call that returned must be in the topic once, a call that did
 * not must be there whole or not at all, and the sequence numbers must run without gaps.
 */
public class FilesystemCrashTest {

    private static final int ROUNDS = Integer.getInteger("messi.crash.rounds", 25);

    @Test
    public void thatKillingAPublisherLosesAndRepeatsNothing() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        Path root = Files.createTempDirectory(Files.createDirectories(Paths.get("target")), "crash-");
        Map<String, Integer> acknowledged = new LinkedHashMap<>(); // round -> calls that returned
        for (int round = 0; round < ROUNDS; round++) {
            acknowledged.put("r" + round, publishAndKill(root, "r" + round, 1 + random.nextInt(120), random.nextInt(8)));
        }

        List<String> stored = new ArrayList<>();
        try (AvroMessiClient client = CrashingPublisher.client(root)) {
            client.topicOf(CrashingPublisher.TOPIC).producer().close(); // recovers what the last kill left
            MessiShard shard = client.topicOf(CrashingPublisher.TOPIC).shardOf("0");
            try (MessiStreamingConsumer consumer = shard.streamingConsumer(shard.cursorAtTrimHorizon())) {
                MessiMessage message;
                while ((message = consumer.receive(0, TimeUnit.SECONDS)) != null) {
                    stored.add(message.getExternalId());
                    assertEquals(message.getProvider().getSequenceNumber(), Integer.toString(stored.size()), "seed " + seed);
                }
            }
        }

        List<String> expected = new ArrayList<>();
        for (Map.Entry<String, Integer> round : acknowledged.entrySet()) {
            List<String> ofRound = stored.stream().filter(id -> id.startsWith(round.getKey() + "-")).collect(Collectors.toList());
            int calls = ofRound.size() / CrashingPublisher.PER_CALL;
            assertEquals(ofRound.size() % CrashingPublisher.PER_CALL, 0, "whole calls, seed " + seed + ": " + ofRound);
            assertTrue(calls >= round.getValue(), "round " + round.getKey() + " lost calls: stored " + calls
                    + " of " + round.getValue() + " acknowledged, seed " + seed);
            for (int call = 0; call < calls; call++) {
                for (int i = 0; i < CrashingPublisher.PER_CALL; i++) {
                    expected.add(round.getKey() + "-" + call + "-" + i);
                }
            }
        }
        assertEquals(stored, expected, "in order and once each, seed " + seed);
        try (Stream<Path> left = Files.walk(root.resolve("tmp"))) {
            List<Path> files = left.filter(Files::isRegularFile)
                    .filter(file -> !file.getFileName().toString().equals(".lock"))
                    .collect(Collectors.toList());
            assertTrue(files.isEmpty(), "nothing is left in the buffer, seed " + seed + ": " + files);
        }
    }

    /**
     * @return how many calls had returned when the process was killed, at least
     */
    private static int publishAndKill(Path root, String round, int afterCalls, int thenMillis)
            throws IOException, InterruptedException {
        Process process = new ProcessBuilder(System.getProperty("java.home") + File.separator + "bin" + File.separator + "java",
                "-Xmx64m", "-cp", classpath(), CrashingPublisher.class.getName(), root.toString(), round)
                .redirectError(root.resolve("publisher-" + round + ".log").toFile())
                .start();
        int acknowledged = 0;
        try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            boolean killed = false;
            String line;
            while ((line = out.readLine()) != null) {
                if (line.startsWith("ACK ")) {
                    acknowledged++;
                }
                if (!killed && acknowledged >= afterCalls) {
                    Thread.sleep(thenMillis);
                    process.toHandle().destroyForcibly(); // SIGKILL: no shutdown hooks, no close
                    killed = true;
                }
            }
        }
        process.waitFor();
        assertTrue(acknowledged >= afterCalls, "the publisher stopped by itself: "
                + Files.readString(root.resolve("publisher-" + round + ".log")));
        return acknowledged;
    }

    private static String classpath() {
        return Stream.of(System.getProperty("java.class.path"), System.getProperty("jdk.module.path"))
                .filter(path -> path != null && !path.isBlank())
                .collect(Collectors.joining(File.pathSeparator));
    }
}
