package no.cantara.messi.kinesis;

import org.testng.annotations.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.testng.Assert.assertEquals;

/**
 * On the module path the factory is found through module-info; on the class path only through META-INF/services.
 */
public class KinesisRegistrationTest {

    @Test
    public void thatTheFactoryIsRegisteredForTheClassPath() throws IOException {
        try (InputStream services = KinesisMessiClientFactory.class
                .getResourceAsStream("/META-INF/services/no.cantara.messi.api.MessiClientFactory")) {
            assertEquals(new String(services.readAllBytes(), StandardCharsets.UTF_8).trim(), KinesisMessiClientFactory.class.getName());
        }
    }
}
