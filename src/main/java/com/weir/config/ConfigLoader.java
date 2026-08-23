package com.weir.config;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves {@link WeirConfig} from process environment variables, falling back
 * to a {@code .env} file in the working directory, and finally to placeholder
 * defaults so the app can start without any setup.
 */
public final class ConfigLoader {

    private static final Logger log = LoggerFactory.getLogger(ConfigLoader.class);

    private static final String SOURCE_DB_CONNECTION_STRING_KEY = "SOURCE_DB_CONNECTION_STRING";
    private static final String SOURCE_DB_USER_KEY = "SOURCE_DB_USER";
    private static final String SOURCE_DB_PASSWORD_KEY = "SOURCE_DB_PASSWORD";
    private static final String KAFKA_BOOTSTRAP_SERVERS_KEY = "KAFKA_BOOTSTRAP_SERVERS";
    private static final String SLOW_CONSUMER_MODE_KEY = "SLOW_CONSUMER_MODE";

    private static final String DEFAULT_SOURCE_DB_CONNECTION_STRING =
            "jdbc:postgresql://localhost:5434/weir";
    private static final String DEFAULT_SOURCE_DB_USER = "weir";
    private static final String DEFAULT_SOURCE_DB_PASSWORD = "weir";
    private static final String DEFAULT_KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_SLOW_CONSUMER_MODE = "false";

    private ConfigLoader() {
    }

    public static WeirConfig load() {
        System.out.println("Loading configuration " + Path.of(".env"));
        return load(Path.of(".env"));
    }

    public static WeirConfig load(Path dotEnvPath) {
        Map<String, String> dotEnv = readDotEnv(dotEnvPath);
        System.out.println("Loaded .env values: " + dotEnv);

        String sourceDbUrl = resolve(
                SOURCE_DB_CONNECTION_STRING_KEY, dotEnv, DEFAULT_SOURCE_DB_CONNECTION_STRING);
        String sourceDbUser = resolve(
                SOURCE_DB_USER_KEY, dotEnv, DEFAULT_SOURCE_DB_USER);
        String sourceDbPassword = resolve(
                SOURCE_DB_PASSWORD_KEY, dotEnv, DEFAULT_SOURCE_DB_PASSWORD);
        String kafkaBootstrapServers = resolve(
                KAFKA_BOOTSTRAP_SERVERS_KEY, dotEnv, DEFAULT_KAFKA_BOOTSTRAP_SERVERS);
        boolean slowConsumerMode = Boolean.parseBoolean(
                resolve(SLOW_CONSUMER_MODE_KEY, dotEnv, DEFAULT_SLOW_CONSUMER_MODE));

        return new WeirConfig(sourceDbUrl, sourceDbUser, sourceDbPassword, kafkaBootstrapServers, slowConsumerMode);
    }

    private static String resolve(String key, Map<String, String> dotEnv, String defaultValue) {
        String fromEnv = System.getenv(key);
        System.out.println("Resolving " + key + ": fromEnv=" + fromEnv + ", fromDotEnv=" + dotEnv.get(key) + ", defaultValue=" + defaultValue);
        if (fromEnv != null && !fromEnv.isBlank()) {
            return fromEnv;
        }
        String fromDotEnv = dotEnv.get(key);
        if (fromDotEnv != null && !fromDotEnv.isBlank()) {
            return fromDotEnv;
        }
        log.warn("{} not set via environment or .env; using placeholder default", key);
        return defaultValue;
    }

    private static Map<String, String> readDotEnv(Path path) {
        Map<String, String> values = new HashMap<>();
        if (!Files.isRegularFile(path)) {
            return values;
        }
        try {
            for (String line : Files.readAllLines(path)) {
                String trimmed = line.trim();
                if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                    continue;
                }
                int separator = trimmed.indexOf('=');
                if (separator <= 0) {
                    continue;
                }
                String key = trimmed.substring(0, separator).trim();
                String value = trimmed.substring(separator + 1).trim();
                if (value.length() >= 2
                        && ((value.startsWith("\"") && value.endsWith("\""))
                            || (value.startsWith("'") && value.endsWith("'")))) {
                    value = value.substring(1, value.length() - 1);
                }
                values.put(key, value);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read .env file at " + path, e);
        }
        return values;
    }
}
