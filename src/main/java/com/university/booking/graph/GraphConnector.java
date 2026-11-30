package com.university.booking.graph;

import com.university.booking.exception.ServiceUnavailableException;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.tinkerpop.gremlin.driver.Client;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.Result;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource.traversal;

/**
 * Подключение к JanusGraph Server по протоколу Gremlin (WebSocket, GraphBinary).
 *
 * <p>Два способа обращения к графу:
 * <ul>
 *   <li>{@link #g()} — удалённый GraphTraversalSource: обходы пишутся на Gremlin в Java и
 *       отправляются на сервер как bytecode (обходы соседей, наследование прав, profile).</li>
 *   <li>{@link #script} — Groovy-скрипт на сервере: management API (схема), пакетная запись
 *       при синхронизации, OLAP через GraphComputer, генерация графа для эксперимента.</li>
 * </ul>
 * Как и Cassandra в lab3, граф — дополнительное хранилище: приложение стартует без него и
 * переподключается по расписанию. Результаты всегда проецируются в Map/строки/числа, поэтому
 * клиенту не нужны сериализаторы JanusGraph (RelationIdentifier и т. п.).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GraphConnector {

    private final GraphProperties props;
    private final AtomicReference<Connection> connection = new AtomicReference<>();

    public record Connection(Cluster cluster, Client client, GraphTraversalSource g) {
    }

    @EventListener(ApplicationReadyEvent.class)
    public void connectOnStartup() {
        tryConnect();
    }

    @Scheduled(fixedDelayString = "${app.graph.reconnect-interval:10s}",
            initialDelayString = "${app.graph.reconnect-interval:10s}")
    public void reconnectIfNeeded() {
        if (connection.get() == null) {
            tryConnect();
        }
    }

    public boolean isConnected() {
        return connection.get() != null;
    }

    public GraphProperties properties() {
        return props;
    }

    public GraphTraversalSource g() {
        return require().g();
    }

    /** Выполнить Groovy-скрипт на сервере и вернуть все результаты. */
    public List<Result> script(String gremlin, Map<String, Object> bindings) {
        Client client = require().client();
        try {
            return client.submit(gremlin, bindings).all()
                    .get(props.requestTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ServiceUnavailableException("JanusGraph: запрос прерван");
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new GraphException("JanusGraph: " + cause.getClass().getSimpleName() + ": " + cause.getMessage(),
                    cause);
        }
    }

    public Object scriptOne(String gremlin, Map<String, Object> bindings) {
        List<Result> results = script(gremlin, bindings);
        return results.isEmpty() ? null : results.getFirst().getObject();
    }

    public Connection require() {
        Connection c = connection.get();
        if (c == null) {
            throw new ServiceUnavailableException("JanusGraph недоступен: нет подключения к серверу");
        }
        return c;
    }

    @PreDestroy
    public void close() {
        Connection c = connection.getAndSet(null);
        if (c != null) {
            closeQuietly(c);
        }
    }

    private synchronized void tryConnect() {
        if (connection.get() != null) {
            return;
        }
        Cluster cluster = null;
        try {
            cluster = Cluster.build(props.host())
                    .port(props.port())
                    .serializer(new GraphBinaryMessageSerializerV1())
                    .maxContentLength(64 * 1024 * 1024)
                    .resultIterationBatchSize(512)
                    .maxWaitForConnection(10_000)
                    .create();
            Client client = cluster.connect().init();
            Object schema = client.submit(GraphSchema.CREATE).one().getObject();
            GraphTraversalSource g = traversal().withRemote(DriverRemoteConnection.using(cluster,
                    props.traversalSource()));
            connection.set(new Connection(cluster, client, g));
            log.atInfo().addKeyValue("event", "graph_connected").addKeyValue("schema", schema)
                    .log("connected to JanusGraph at {}:{}", props.host(), props.port());
        } catch (Exception e) {
            if (cluster != null) {
                cluster.closeAsync();
            }
            log.atWarn().addKeyValue("event", "graph_unavailable")
                    .log("JanusGraph is not available, will retry: {}", e.getMessage());
        }
    }

    private static void closeQuietly(Connection c) {
        try {
            c.g().close();
        } catch (Exception ignored) {
            // соединение и так закрывается вместе с кластером
        }
        c.client().close();
        c.cluster().close();
    }
}
