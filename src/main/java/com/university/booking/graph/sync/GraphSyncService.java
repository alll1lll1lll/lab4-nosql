package com.university.booking.graph.sync;

import com.university.booking.events.DomainChangeEvent;
import com.university.booking.events.GraphResyncRequested;
import com.university.booking.graph.GraphConnector;
import com.university.booking.graph.projection.GraphModel;
import com.university.booking.exception.ConflictException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Синхронизация графовой проекции с MongoDB.
 *
 * <p>Граф не пишется в той же транзакции, что MongoDB (распределённой транзакции между ними нет).
 * Вместо этого:
 * <ol>
 *   <li>сервисы после коммита публикуют {@link DomainChangeEvent}; здесь он превращается в
 *       «грязные» uid вершин или id заявок;</li>
 *   <li>раз в {@code app.graph.sync-interval} грязное множество сверяется частично (только
 *       затронутые вершины и их рёбра) — граф отстаёт от MongoDB на секунды
 *       (eventual consistency);</li>
 *   <li>раз в {@code app.graph.full-reconcile-interval}, после (пере)подключения и по запросу
 *       администратора выполняется полная сверка: она исправляет всё, что пропустили события
 *       (падение приложения между коммитом и записью в граф, недоступность JanusGraph,
 *       массовая загрузка в обход сервисов, ручная порча графа).</li>
 * </ol>
 * Если запись в граф не удалась, грязные ключи возвращаются в очередь и повторяются.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class GraphSyncService {

    private final GraphConnector graph;
    private final GraphReconciler reconciler;

    private final Set<String> dirtyVertices = ConcurrentHashMap.newKeySet();
    private final Set<String> dirtyBookings = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean fullRequested = new AtomicBoolean(true);
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicReference<ReconcileReport> lastFull = new AtomicReference<>();
    private final AtomicReference<ReconcileReport> lastIncremental = new AtomicReference<>();
    private final AtomicReference<String> lastError = new AtomicReference<>();
    private final AtomicLong incrementalRuns = new AtomicLong();
    private final AtomicLong incrementalFixes = new AtomicLong();
    private final AtomicReference<Instant> lastSyncAt = new AtomicReference<>();
    private final AtomicReference<Instant> retryFullAfter = new AtomicReference<>(Instant.EPOCH);
    private static final java.time.Duration FULL_RETRY_BACKOFF = java.time.Duration.ofMinutes(1);

    @EventListener
    public void onDomainChange(DomainChangeEvent event) {
        String id = event.entityId();
        if (id == null) {
            return;
        }
        switch (event.type().getEntityType()) {
            case BOOKING -> dirtyBookings.add(id);
            case PERSON -> dirtyVertices.add(GraphModel.uid(GraphModel.PERSON, id));
            case ORGANIZATION -> dirtyVertices.add(GraphModel.uid(GraphModel.ORGANIZATION, id));
            case ROOM -> {
                dirtyVertices.add(GraphModel.uid(GraphModel.ROOM, id));
                int dash = id.indexOf('-');
                dirtyVertices.add(GraphModel.uid(GraphModel.BUILDING, dash > 0 ? id.substring(0, dash) : id));
            }
            default -> {
                // категории и события экспериментов в граф не попадают
            }
        }
    }

    @EventListener
    public void onResyncRequested(GraphResyncRequested event) {
        log.atInfo().addKeyValue("event", "graph_full_requested").addKeyValue("reason", event.reason())
                .log("full graph reconcile requested: {}", event.reason());
        fullRequested.set(true);
    }

    @Scheduled(fixedDelayString = "${app.graph.sync-interval:3s}", initialDelayString = "${app.graph.sync-interval:3s}")
    public void syncTick() {
        if (!graph.isConnected() || !lock.tryLock()) {
            return;
        }
        try {
            // после неудачной полной сверки — пауза, чтобы не перегружать JanusGraph повторами
            if (Instant.now().isAfter(retryFullAfter.get()) && fullRequested.getAndSet(false)) {
                dirtyVertices.clear();
                dirtyBookings.clear();
                runFull(false, false);
                return;
            }
            drainIncremental();
        } catch (RuntimeException e) {
            lastError.set(Instant.now() + " " + e.getMessage());
            log.atWarn().addKeyValue("event", "graph_sync_failed").log("graph sync failed: {}", e.getMessage());
        } finally {
            lock.unlock();
        }
    }

    @Scheduled(fixedDelayString = "${app.graph.full-reconcile-interval:10m}",
            initialDelayString = "${app.graph.full-reconcile-interval:10m}")
    public void scheduledFull() {
        fullRequested.set(true);
    }

    /** Ручная полная сверка (POST /api/graph/sync/reconcile). */
    public ReconcileReport reconcileNow(boolean dryRun, boolean scan) {
        graph.require();
        if (!lock.tryLock()) {
            throw new ConflictException("Синхронизация графа уже выполняется, повторите позже");
        }
        try {
            return runFull(dryRun, scan);
        } finally {
            lock.unlock();
        }
    }

    /** Испортить граф в обход синхронизации, чтобы показать работу сверки. */
    @SuppressWarnings("unchecked")
    public Map<String, Object> simulateDrift(int dropEdges) {
        Map<String, Object> bindings = new java.util.HashMap<>();
        bindings.put("dropEdges", Math.max(0, Math.min(dropEdges, 1000)));
        return (Map<String, Object>) graph.scriptOne(GraphScripts.SIMULATE_DRIFT, bindings);
    }

    public Map<String, Object> status() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("connected", graph.isConnected());
        s.put("pendingVertices", dirtyVertices.size());
        s.put("pendingBookings", dirtyBookings.size());
        s.put("fullRequested", fullRequested.get());
        s.put("incrementalRuns", incrementalRuns.get());
        s.put("incrementalFixes", incrementalFixes.get());
        s.put("lastSyncAt", lastSyncAt.get());
        s.put("lastError", lastError.get());
        s.put("lastFull", lastFull.get());
        s.put("lastIncremental", lastIncremental.get());
        return s;
    }

    private ReconcileReport runFull(boolean dryRun, boolean scan) {
        ReconcileReport report;
        try {
            report = reconciler.full(dryRun, scan);
        } catch (RuntimeException e) {
            if (!dryRun) {
                fullRequested.set(true);
                retryFullAfter.set(Instant.now().plus(FULL_RETRY_BACKOFF));
            }
            throw e;
        }
        lastFull.set(report);
        lastSyncAt.set(Instant.now());
        lastError.set(null);
        return report;
    }

    private void drainIncremental() {
        Set<String> vertices = drain(dirtyVertices);
        Set<String> bookings = drain(dirtyBookings);
        if (vertices.isEmpty() && bookings.isEmpty()) {
            return;
        }
        try {
            if (!vertices.isEmpty()) {
                record(reconciler.scope(vertices, false));
            }
            if (!bookings.isEmpty()) {
                record(reconciler.bookings(bookings, false));
            }
            lastSyncAt.set(Instant.now());
            lastError.set(null);
        } catch (RuntimeException e) {
            dirtyVertices.addAll(vertices);
            dirtyBookings.addAll(bookings);
            throw e;
        }
    }

    private void record(ReconcileReport report) {
        incrementalRuns.incrementAndGet();
        incrementalFixes.addAndGet(report.diff().values().stream().mapToInt(Integer::intValue).sum());
        lastIncremental.set(report);
    }

    private static Set<String> drain(Set<String> source) {
        Set<String> copy = new HashSet<>(source);
        source.removeAll(copy);
        return copy;
    }
}
