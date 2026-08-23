package com.weir.config;

/**
 * Immutable application configuration resolved from environment variables
 * (or a .env file as a fallback) via {@link ConfigLoader}.
 */
public record WeirConfig(
        String sourceDbUrl,
        String sourceDbUser,
        String sourceDbPassword,
        String kafkaBootstrapServers,
        boolean slowConsumerMode) {
}
