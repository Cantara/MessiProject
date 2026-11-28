package no.cantara.messi.filesystem;

import org.testng.annotations.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.testng.Assert.assertEquals;

/**
 * On the module path the factory is found through module-info; on the class path only through META-INF/services.
 */
public class FilesystemRegistrationTest {

    @Test
    public void thatTheFactoryIsRegisteredForTheClassPath() throws IOException {
        try (InputStream services = FilesystemMessiClientFactory.class
                .getResourceAsStream("/META-INF/services/no.cantara.messi.api.MessiClientFactory")) {
            assertEquals(new String(services.readAllBytes(), StandardCharsets.UTF_8).trim(), FilesystemMessiClientFactory.class.getName());
        }
    }
}
