package no.cantara.messi.filesystem;

import org.testng.annotations.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

public class FilesystemAvroStoreTest {

    private static Path folder() throws IOException {
        return Files.createTempDirectory(Files.createDirectories(Paths.get("target")), "store-").resolve("new");
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    public void thatTheLocationDoesNotDependOnTheFolderExisting() throws IOException {
        Path folder = folder();
        String before = new FilesystemAvroStore(folder).location();
        Files.createDirectories(folder);
        assertEquals(new FilesystemAvroStore(folder).location(), before);
    }

    @Test
    public void thatAKeyIsCreatedOnce() throws IOException {
        FilesystemAvroStore store = new FilesystemAvroStore(folder());
        assertFalse(store.exists("t/segments/0.avro"));
        assertNull(store.open("t/segments/0.avro"));
        assertNull(store.get("t/segments/0.avro"));
        assertTrue(store.createIfAbsent("t/segments/0.avro", bytes("first")));
        assertTrue(store.createIfAbsent("t/segments/0.avro", bytes("first")), "the same bytes again");
        assertFalse(store.createIfAbsent("t/segments/0.avro", bytes("second")));
        assertEquals(store.get("t/segments/0.avro"), bytes("first"));
        assertEquals(store.open("t/segments/0.avro").read(1, 3), bytes("irs"));
        assertEquals(store.list("t/segments/"), List.of("0.avro"), "no temporary files");
        assertEquals(store.list("nothing/"), List.of());
        assertThrows(IllegalArgumentException.class, () -> store.exists("../outside"));
    }
}
