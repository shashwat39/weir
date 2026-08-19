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

        assertNotNull(config.dbConnectionString());
        assertNotNull(config.kafkaBootstrapServers());
    }

    @Test
    void loadReadsValuesFromDotEnvFile() throws IOException {
        Path dotEnv = Files.createTempFile("weir-test", ".env");
        try {
            Files.writeString(dotEnv, """
                    # comment line
                    DB_CONNECTION_STRING=jdbc:postgresql://db:5432/testdb
                    KAFKA_BOOTSTRAP_SERVERS=broker:9092
                    """);

            WeirConfig config = ConfigLoader.load(dotEnv);

            assertEquals("jdbc:postgresql://db:5432/testdb", config.dbConnectionString());
            assertEquals("broker:9092", config.kafkaBootstrapServers());
        } finally {
            Files.deleteIfExists(dotEnv);
        }
    }
}
