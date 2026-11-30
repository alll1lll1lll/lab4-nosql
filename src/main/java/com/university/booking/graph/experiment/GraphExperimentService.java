package com.university.booking.graph.experiment;

import com.university.booking.exception.ValidationException;
import com.university.booking.graph.GraphConnector;
import com.university.booking.graph.query.GraphAnalyticsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Эксперимент: глубокий обход разреженного графа.
 *
 * <p>Граф: n вершин exp_node; у каждой вершины i &gt; 0 одно входящее ребро exp_link от случайной
 * вершины из окна [i-window, i-1] (дерево — граф связный) и с вероятностью extra ещё одно
 * (появляются альтернативные пути). Средняя степень ≈ 2·(1+extra) — граф разреженный.
 *
 * <p>Обход: от вершины 0 по исходящим рёбрам на глубину d с отсечением повторов
 * {@code repeat(out('exp_link').dedup().barrier()).emit().times(d).count()} — barrier()
 * заставляет обрабатывать уровень целиком (BFS), dedup() — не заходить в вершину дважды.
 * Для каждой глубины замеряется задержка (несколько повторов) и по profile() — сколько вершин
 * достигнуто и сколько рёбер пройдено.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class GraphExperimentService {

    private static final String EXP_NODE = "exp_node";
    private static final String EXP_LINK = "exp_link";

    /** Порция генерации: вершины [start, end) одной транзакцией. prev — id последних window вершин. */
    static final String GENERATE_CHUNK = """
            def rnd = new Random(seed + start)
            def byId = [:]
            if (!prev.isEmpty()) { g.V(prev.toArray()).toList().each { byId[it.id()] = it } }
            def window = prev.collect { byId[it] }
            def edges = 0
            for (long i = start; i < end; i++) {
              def v = graph.addVertex(T.label, 'exp_node', 'expRun', run, 'expNo', i)
              if (!window.isEmpty()) {
                int w = window.size()
                def p = window[w - 1 - rnd.nextInt(w)]
                p.addEdge('exp_link', v); edges++
                if (w > 1 && rnd.nextDouble() < extra) {
                  def q = window[w - 1 - rnd.nextInt(w)]
                  if (!q.is(p)) { q.addEdge('exp_link', v); edges++ }
                }
              }
              window << v
              if (window.size() > win) { window.remove(0) }
            }
            graph.tx().commit()
            [[ids: window.collect { it.id() }, edges: edges]]
            """;

    /** Удалить вершины одного прогона по композитному индексу expNodesByNo (без полного скана). */
    static final String DROP_RUN_CHUNK = """
            def vs = g.V().has('exp_node', 'expRun', run).has('expNo', within(nos)).toList()
            if (vs.isEmpty()) { return 0 }
            // смежность всей порции читается одним мультизапросом (query.batch), а не по вершине
            g.V(vs).bothE().drop().iterate()
            g.V(vs).drop().iterate()
            graph.tx().commit()
            vs.size()
            """;

    /** Подчистить остатки (прогоны, о которых приложение не знает): скан по метке. */
    static final String DROP_SCAN_CHUNK = """
            def n = g.V().hasLabel('exp_node').limit(chunkSize).count().next()
            g.V().hasLabel('exp_node').limit(chunkSize).drop().iterate()
            graph.tx().commit()
            n
            """;

    private final GraphConnector graph;
    private final GraphAnalyticsService analytics;
    private static final int DROP_CHUNK_SIZE = 250;

    private final java.util.concurrent.ExecutorService cleaner = java.util.concurrent.Executors.newSingleThreadExecutor(
            r -> new Thread(r, "graph-exp-reset"));
    private final java.util.concurrent.atomic.AtomicBoolean resetRunning = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicLong resetDropped = new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong resetMs = new java.util.concurrent.atomic.AtomicLong();
    private final AtomicReference<String> resetError = new AtomicReference<>();
    private final AtomicReference<java.time.Instant> resetStartedAt = new AtomicReference<>();

    private final AtomicReference<Map<String, Object>> lastRun = new AtomicReference<>();
    private final Map<String, Map<String, Object>> runs = new java.util.concurrent.ConcurrentHashMap<>();

    public Map<String, Object> generate(int nodes, int window, double extra, long seed, int chunk) {
        if (resetRunning.get()) {
            throw new com.university.booking.exception.ConflictException("Идёт удаление прежнего графа эксперимента: "
                    + "GET /api/graph/experiment/status");
        }
        if (nodes < 2 || nodes > 1_000_000 || window < 1 || extra < 0 || extra > 1 || chunk < 100) {
            throw new ValidationException("nodes 2..1000000, window >= 1, extra 0..1, chunk >= 100");
        }
        String run = "r" + System.currentTimeMillis();
        long t0 = System.nanoTime();
        List<Object> prev = new ArrayList<>();
        long edges = 0;
        for (long start = 0; start < nodes; start += chunk) {
            long end = Math.min(nodes, start + chunk);
            Map<String, Object> b = new HashMap<>();
            b.put("run", run);
            b.put("start", start);
            b.put("end", end);
            b.put("prev", prev);
            b.put("win", window);
            b.put("extra", extra);
            b.put("seed", seed);
            Map<String, Object> r = asMap(graph.scriptOne(GENERATE_CHUNK, b));
            prev = new ArrayList<>((List<?>) r.get("ids"));
            edges += ((Number) r.get("edges")).longValue();
            log.atInfo().addKeyValue("event", "graph_exp_generate").addKeyValue("run", run)
                    .addKeyValue("done", end).log("generated {} / {} exp nodes", end, nodes);
        }
        long ms = (System.nanoTime() - t0) / 1_000_000;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("run", run);
        result.put("nodes", nodes);
        result.put("edges", edges);
        result.put("window", window);
        result.put("extra", extra);
        result.put("avgDegree", Math.round(2.0 * edges / nodes * 1000) / 1000.0);
        result.put("generateMs", ms);
        result.put("elementsPerSec", Math.round((nodes + edges) * 1000.0 / Math.max(ms, 1)));
        lastRun.set(result);
        runs.put(run, result);
        return result;
    }

    /**
     * @param reachedVertices    различных вершин достигнуто (без стартовой)
     * @param edgesTraversed     рёбер прочитано шагом out() (по profile)
     * @param duplicatesFiltered рёбер вели в уже посещённую вершину и отсечены dedup()
     */
    public record DepthResult(int depth, long reachedVertices, long edgesTraversed, long duplicatesFiltered,
                              double serverMs, List<Double> latenciesMs, double medianMs, double p95Ms,
                              double minMs) {
    }

    public Map<String, Object> deep(String run, List<Integer> depths, int repeats, long startNo) {
        String runId = run != null ? run : lastRun.get() == null ? null : (String) lastRun.get().get("run");
        if (runId == null) {
            throw new ValidationException("Сначала сгенерируйте граф: POST /api/graph/experiment/generate");
        }
        if (repeats < 1 || repeats > 50) {
            throw new ValidationException("repeats 1..50");
        }
        // прогрев: первый обход подгружает классы и соединения
        traverse(runId, startNo, 1);
        List<DepthResult> results = new ArrayList<>();
        for (int depth : depths) {
            List<Double> lat = new ArrayList<>();
            long reached = 0;
            for (int i = 0; i < repeats; i++) {
                long t0 = System.nanoTime();
                reached = traverse(runId, startNo, depth);
                lat.add((System.nanoTime() - t0) / 1_000_000.0);
            }
            Map<String, Object> profile = analytics.profile("deep",
                    Map.of("arg", runId, "startNo", startNo, "depth", depth));
            long[] counts = vertexStepCounts(profile);
            double[] sorted = lat.stream().mapToDouble(Double::doubleValue).sorted().toArray();
            results.add(new DepthResult(depth, reached, counts[0], counts[0] - reached,
                    round(((Number) profile.get("totalMs")).doubleValue()),
                    lat.stream().map(GraphExperimentService::round).toList(),
                    round(percentile(sorted, 0.5)), round(percentile(sorted, 0.95)), round(sorted[0])));
            log.atInfo().addKeyValue("event", "graph_exp_deep").addKeyValue("depth", depth)
                    .addKeyValue("reached", reached).addKeyValue("edges", counts[0])
                    .log("deep traversal depth {}: {} vertices", depth, reached);
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("run", runId);
        result.put("graph", lastRun.get());
        result.put("startNo", startNo);
        result.put("repeats", repeats);
        result.put("query", "g.V().has('exp_node','expRun',run).has('expNo',start)"
                + ".repeat(out('exp_link').dedup().barrier()).emit().times(d).count()");
        result.put("results", results);
        return result;
    }

    /**
     * Удалить граф эксперимента в фоне. Известные прогоны удаляются по индексу expNodesByNo
     * небольшими транзакциями (по 250 вершин), при scan=true остатки — сканом по метке exp_node.
     * Удаление намного дороже вставки: для каждой вершины читается её смежность и пишутся
     * tombstone на обоих концах каждого ребра, поэтому задача фоновая, прогресс — в status().
     */
    public synchronized Map<String, Object> startReset(boolean scan, String runId, Long runNodes) {
        if (runId != null && runNodes != null) {
            runs.put(runId, Map.of("run", runId, "nodes", runNodes));
        }
        if (resetRunning.get()) {
            return status();
        }
        resetRunning.set(true);
        resetDropped.set(0);
        resetError.set(null);
        resetStartedAt.set(java.time.Instant.now());
        List<Map<String, Object>> todo = new ArrayList<>(runs.values());
        runs.clear();
        lastRun.set(null);
        cleaner.submit(() -> runReset(todo, scan));
        return status();
    }

    public Map<String, Object> status() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("lastRun", lastRun.get());
        s.put("knownRuns", new ArrayList<>(runs.keySet()));
        s.put("resetRunning", resetRunning.get());
        s.put("resetDropped", resetDropped.get());
        s.put("resetStartedAt", resetStartedAt.get());
        s.put("resetMs", resetMs.get());
        s.put("resetError", resetError.get());
        return s;
    }

    private void runReset(List<Map<String, Object>> todo, boolean scan) {
        long t0 = System.nanoTime();
        try {
            for (Map<String, Object> run : todo) {
                long nodes = ((Number) run.get("nodes")).longValue();
                for (long start = 0; start < nodes; start += DROP_CHUNK_SIZE) {
                    List<Long> nos = new ArrayList<>();
                    for (long i = start; i < Math.min(nodes, start + DROP_CHUNK_SIZE); i++) {
                        nos.add(i);
                    }
                    Map<String, Object> b = new HashMap<>();
                    b.put("run", run.get("run"));
                    b.put("nos", nos);
                    resetDropped.addAndGet(count(graph.scriptOne(DROP_RUN_CHUNK, b)));
                }
            }
            if (scan) {
                long dropped;
                do {
                    dropped = count(graph.scriptOne(DROP_SCAN_CHUNK, Map.of("chunkSize", DROP_CHUNK_SIZE)));
                    resetDropped.addAndGet(dropped);
                } while (dropped > 0);
            }
        } catch (RuntimeException e) {
            resetError.set(e.getMessage());
            todo.forEach(r -> runs.putIfAbsent((String) r.get("run"), r));
            log.atWarn().addKeyValue("event", "graph_exp_reset_failed").log("experiment reset failed: {}", e.getMessage());
        } finally {
            resetMs.set((System.nanoTime() - t0) / 1_000_000);
            resetRunning.set(false);
            log.atInfo().addKeyValue("event", "graph_exp_reset").addKeyValue("dropped", resetDropped.get())
                    .addKeyValue("ms", resetMs.get()).log("experiment graph reset: {} vertices", resetDropped.get());
        }
    }

    private static long count(Object value) {
        return value instanceof Number n ? n.longValue() : 0;
    }

    private long traverse(String run, long startNo, int depth) {
        return graph.g().V().has(EXP_NODE, "expRun", run).has("expNo", startNo)
                .repeat(__.out(EXP_LINK).dedup().barrier()).emit().times(depth).count().next();
    }

    /** Сумма элементов/траверсеров шагов JanusGraphVertexStep (out) внутри repeat. */
    @SuppressWarnings("unchecked")
    private static long[] vertexStepCounts(Map<String, Object> profile) {
        long[] acc = new long[2];
        for (Object s : (List<Object>) profile.get("steps")) {
            collect((Map<String, Object>) s, acc);
        }
        return acc;
    }

    @SuppressWarnings("unchecked")
    private static void collect(Map<String, Object> m, long[] acc) {
        String name = String.valueOf(m.get("name"));
        if (name.startsWith("JanusGraphVertexStep(OUT")) {
            acc[0] += m.get("elements") instanceof Number n ? n.longValue() : 0;
            acc[1] += m.get("traversers") instanceof Number n ? n.longValue() : 0;
        }
        for (Object n : (List<Object>) m.getOrDefault("nested", List.of())) {
            collect((Map<String, Object>) n, acc);
        }
    }

    private static double percentile(double[] sorted, double q) {
        int idx = (int) Math.ceil(q * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, idx))];
    }

    private static double round(double v) {
        return Math.round(v * 100) / 100.0;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        return (Map<String, Object>) o;
    }

    public static List<Integer> parseDepths(String csv) {
        return Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).map(Integer::parseInt)
                .toList();
    }
}
