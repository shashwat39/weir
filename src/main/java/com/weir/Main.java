package com.weir;

import com.weir.config.ConfigLoader;
import com.weir.config.WeirConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        log.info("Weir starting");

        WeirConfig config = ConfigLoader.load();
        log.debug("Loaded config: dbConnectionString={}, kafkaBootstrapServers={}",
                config.dbConnectionString(), config.kafkaBootstrapServers());
    }

    private Main() {
    }
}
