package com.weir.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class ConfigLoaderTest {

    @Test
    void loadFallsBackToPlaceholderDefaultsWhenNoEnvOrDotEnvFileIsPresent() {
        WeirConfig config = ConfigLoader.load(Path.of("nonexistent.env"));

        assertNotNull(config.sourceDbUrl());
        assertNotNull(config.sourceDbUser());
        assertNotNull(config.sourceDbPassword());
        assertNotNull(config.kafkaBootstrapServers());
        assertEquals(false, config.slowConsumerMode());
    }

    @Test
    void loadReadsValuesFromDotEnvFile() throws IOException {
        Path dotEnv = Files.createTempFile("weir-test", ".env");
        try {
            Files.writeString(dotEnv, """
                    # comment line
                    SOURCE_DB_CONNECTION_STRING=jdbc:postgresql://db:5432/testdb
                    SOURCE_DB_USER=testuser
                    SOURCE_DB_PASSWORD=testpass
                    KAFKA_BOOTSTRAP_SERVERS=broker:9092
                    SLOW_CONSUMER_MODE=true
                    """);

            WeirConfig config = ConfigLoader.load(dotEnv);

            assertEquals("jdbc:postgresql://db:5432/testdb", config.sourceDbUrl());
            assertEquals("testuser", config.sourceDbUser());
            assertEquals("testpass", config.sourceDbPassword());
            assertEquals("broker:9092", config.kafkaBootstrapServers());
            assertEquals(true, config.slowConsumerMode());
        } finally {
            Files.deleteIfExists(dotEnv);
        }
    }
}
