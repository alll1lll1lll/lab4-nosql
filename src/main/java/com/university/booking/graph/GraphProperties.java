package com.university.booking.graph;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/** Настройки подключения к JanusGraph Server: app.graph.* */
@ConfigurationProperties("app.graph")
public record GraphProperties(
        @DefaultValue("localhost") String host,
        @DefaultValue("8182") int port,
        @DefaultValue("g") String traversalSource,
        @DefaultValue("10s") Duration reconnectInterval,
        @DefaultValue("120s") Duration requestTimeout,
        @DefaultValue("2000") int writeBatchSize,
        @DefaultValue("3s") Duration syncInterval,
        @DefaultValue("10m") Duration fullReconcileInterval) {
}
