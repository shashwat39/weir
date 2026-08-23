package com.weir;

import com.weir.config.ConfigLoader;
import com.weir.config.WeirConfig;
import com.weir.source.RawReplicationStreamer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws Exception {
        log.info("Weir starting");

        WeirConfig config = ConfigLoader.load();
        log.debug("Loaded config: sourceDbUrl={}, kafkaBootstrapServers={}, slowConsumerMode={}",
                config.sourceDbUrl(), config.kafkaBootstrapServers(), config.slowConsumerMode());

        new RawReplicationStreamer(
                        config.sourceDbUrl(), config.sourceDbUser(), config.sourceDbPassword(),
                        config.slowConsumerMode())
                .run();
    }

    private Main() {
    }
}
