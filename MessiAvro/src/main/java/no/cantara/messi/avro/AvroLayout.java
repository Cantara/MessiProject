package no.cantara.messi.avro;

import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

/**
 * The keys of a store: {@code <topic>/shards/<shard>/segments/<19 digits>.avro},
 * {@code <topic>/metadata/k<hex of the key>} and {@code <topic>/shard-count}. The same keys in every store, so a topic can be copied from one to
 * another.
 */
final class AvroLayout {

    private static final int MAX_TOPIC_FOLDER = 200;
    private static final int MAX_METADATA_KEY_BYTES = 127;
    private static final Pattern WINDOWS_DEVICE = Pattern.compile("(con|prn|aux|nul|com[0-9]|lpt[0-9])(\\..*)?");
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private AvroLayout() {
    }

    /**
     * The topic name as one part of a key and as a folder name, also on file systems that ignore case: an upper case
     * letter is {@code ^} and the lower case letter, other characters are {@code %} and two hex digits per byte.
     */
    static String topicFolder(String topic) {
        if (topic == null || topic.isEmpty()) {
            throw new IllegalArgumentException("The topic name is empty");
        }
        byte[] bytes = topic.getBytes(StandardCharsets.UTF_8);
        StringBuilder folder = new StringBuilder(bytes.length);
        for (int i = 0; i < bytes.length; i++) {
            char c = (char) (bytes[i] & 0xff);
            boolean innerDot = c == '.' && i > 0 && i < bytes.length - 1;
            if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || innerDot) {
                folder.append(c);
            } else if (c >= 'A' && c <= 'Z') {
                folder.append('^').append((char) (c + ('a' - 'A')));
            } else {
                folder.append('%').append(HEX[c >> 4]).append(HEX[c & 0xf]);
            }
        }
        String name = WINDOWS_DEVICE.matcher(folder).matches() ? "~" + folder : folder.toString();
        if (name.length() > MAX_TOPIC_FOLDER) {
            throw new IllegalArgumentException("The topic name is too long: " + topic);
        }
        return name;
    }

    static String segmentKey(String topic, String shardId, long segment) {
        return topicFolder(topic) + "/shards/" + shardId + "/segments/" + segmentName(segment) + ".avro";
    }

    /**
     * Holds the number of shards of the topic, as digits. Topics of 1.0 have one shard and no such object.
     */
    static String shardCountKey(String topic) {
        return topicFolder(topic) + "/shard-count";
    }

    static String segmentName(long segment) {
        return String.format("%019d", segment);
    }

    static String metadataFolder(String topic) {
        return topicFolder(topic) + "/metadata/";
    }

    static String metadataName(String key) {
        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_METADATA_KEY_BYTES) {
            throw new IllegalArgumentException("A metadata key is at most " + MAX_METADATA_KEY_BYTES + " bytes in UTF-8: " + key);
        }
        StringBuilder name = new StringBuilder("k");
        for (byte b : bytes) {
            name.append(HEX[(b >> 4) & 0xf]).append(HEX[b & 0xf]);
        }
        return name.toString();
    }

    /**
     * @return the metadata key of a name, or null if the name is not one of ours
     */
    static String metadataKey(String name) {
        if (!name.matches("k([0-9a-f]{2})*")) {
            return null;
        }
        byte[] bytes = new byte[(name.length() - 1) / 2];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) Integer.parseInt(name.substring(1 + 2 * i, 3 + 2 * i), 16);
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
