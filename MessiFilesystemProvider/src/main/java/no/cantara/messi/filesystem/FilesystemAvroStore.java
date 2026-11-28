package no.cantara.messi.filesystem;

import java.util.UUID;
import no.cantara.messi.avro.AvroStore;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Keys as files under a folder. A new file is written aside, forced to disk and then hard-linked to its name, which
 * fails if the name is taken: the conditional create. The file system must support hard links.
 */
public class FilesystemAvroStore implements AvroStore {

    private final Path root;

    public FilesystemAvroStore(Path folder) {
        this.root = folder.toAbsolutePath().normalize();
    }

    @Override
    public String location() {
        // not toUri(): it ends with a slash only once the folder exists
        return "filesystem:" + root;
    }

    @Override
    public boolean exists(String key) {
        return Files.isRegularFile(path(key));
    }

    @Override
    public boolean createIfAbsent(String key, byte[] content) throws IOException {
        Path target = path(key);
        Path folder = createFolder(target.getParent());
        Path temporary = writeAside(folder, content);
        try {
            Files.createLink(target, temporary);
            force(folder);
            return true;
        } catch (FileAlreadyExistsException e) {
            return Arrays.equals(content, get(key)); // the same bytes: an earlier attempt did create it
        } catch (UnsupportedOperationException e) {
            throw new IOException("The file system of " + root + " does not support hard links", e);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    @Override
    public Blob open(String key) throws IOException {
        Path file = path(key);
        long size;
        try {
            size = Files.size(file);
        } catch (NoSuchFileException e) {
            return null;
        }
        return new Blob() {
            @Override
            public long size() {
                return size;
            }

            @Override
            public byte[] read(long offset, int length) throws IOException {
                // not a channel: an interrupted reader must get an InterruptedException from Messi, not a closed file
                try (RandomAccessFile in = new RandomAccessFile(file.toFile(), "r")) {
                    byte[] bytes = new byte[length];
                    in.seek(offset);
                    in.readFully(bytes);
                    return bytes;
                }
            }
        };
    }

    @Override
    public byte[] get(String key) throws IOException {
        try {
            return Files.readAllBytes(path(key));
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    @Override
    public void put(String key, byte[] content) throws IOException {
        Path target = path(key);
        Path folder = createFolder(target.getParent());
        Path temporary = writeAside(folder, content);
        try {
            Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            force(folder);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    @Override
    public void delete(String key) throws IOException {
        Files.deleteIfExists(path(key));
    }

    @Override
    public List<String> list(String folder) throws IOException {
        try (Stream<Path> files = Files.list(path(folder))) {
            return files.filter(Files::isRegularFile)
                    .map(file -> file.getFileName().toString())
                    .filter(name -> !name.startsWith("."))
                    .sorted()
                    .collect(Collectors.toList());
        } catch (NoSuchFileException e) {
            return List.of();
        }
    }

    private Path path(String key) {
        Path path = root.resolve(key).normalize();
        if (!path.startsWith(root)) {
            throw new IllegalArgumentException("Not a key of this store: " + key);
        }
        return path;
    }

    private Path createFolder(Path folder) throws IOException {
        if (!Files.isDirectory(folder)) {
            Files.createDirectories(folder);
            for (Path parent = folder.getParent(); parent != null && parent.startsWith(root); parent = parent.getParent()) {
                force(parent);
            }
        }
        return folder;
    }

    private static Path writeAside(Path folder, byte[] content) throws IOException {
        // not createTempFile: its files are readable by their owner only, and readers may be other users
        Path temporary = Files.createFile(folder.resolve("." + UUID.randomUUID() + ".tmp"));
        try (FileOutputStream out = new FileOutputStream(temporary.toFile())) {
            out.write(content);
            out.getFD().sync();
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(temporary);
            throw e;
        }
        return temporary;
    }

    private static void force(Path folder) {
        try (FileChannel channel = FileChannel.open(folder, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException e) {
            // not every platform lets a folder be forced
        }
    }

    @Override
    public String toString() {
        return "FilesystemAvroStore{" + root + '}';
    }
}
