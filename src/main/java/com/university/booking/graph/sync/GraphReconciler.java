package com.university.booking.graph.sync;

import com.university.booking.graph.GraphConnector;
import com.university.booking.graph.projection.GraphModel;
import com.university.booking.graph.projection.GraphModel.EdgeSpec;
import com.university.booking.graph.projection.GraphModel.VertexSpec;
import com.university.booking.graph.projection.ProjectionBuilder;
import com.university.booking.graph.projection.ProjectionBuilder.Projection;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.tinkerpop.gremlin.driver.Result;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Сверка графовой проекции с исходным хранилищем.
 *
 * <p>Алгоритм: построить ожидаемый граф по MongoDB ({@link ProjectionBuilder}), прочитать
 * фактический из JanusGraph, сравнить по стабильным ключам (uid вершины, eid ребра) и применить
 * минимальный набор исправлений. Категории расхождений:
 * <ul>
 *   <li>missing — есть в MongoDB, нет в графе (событие потеряно, граф был недоступен);</li>
 *   <li>changed — свойства или концы ребра отличаются (пропущено обновление);</li>
 *   <li>extra — есть в графе, нет в MongoDB (пропущено удаление);</li>
 *   <li>duplicate — несколько элементов с одним ключом (повтор записи без идемпотентности);</li>
 *   <li>orphan — элемент графа без стабильного ключа (записан в обход синхронизации).</li>
 * </ul>
 * Порядок исправления: удалить лишние рёбра → удалить лишние вершины → создать/обновить вершины →
 * создать/обновить рёбра. Каждая запись идемпотентна (поиск по uid/eid), поэтому повторная сверка
 * после сбоя посередине безопасна.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GraphReconciler {

    private static final Set<String> SERVICE_KEYS = Set.of("uid", "eid", "kind", "syncedAt");
    private static final int MAX_SAMPLES = 20;

    private final GraphConnector graph;
    private final ProjectionBuilder projections;

    /**
     * Полная сверка всего графа (кроме вершин эксперимента).
     *
     * @param scan false — вершины через индекс byKind, рёбра — исходящие из них (без полного
     *             скана хранилища); true — скан по меткам: дольше, но находит и элементы,
     *             записанные в граф в обход синхронизации.
     */
    public ReconcileReport full(boolean dryRun, boolean scan) {
        Instant started = Instant.now();
        long t0 = System.nanoTime();
        Projection expected = projections.full();
        List<Map<String, Object>> actualV = read(GraphScripts.READ_VERTICES, bindings(
                "labels", GraphModel.VERTEX_LABELS, "uids", null, "scan", scan));
        List<Map<String, Object>> actualE = read(GraphScripts.READ_EDGES, bindings(
                "labels", GraphModel.EDGE_LABELS, "vertexLabels", GraphModel.VERTEX_LABELS,
                "uids", null, "eids", null, "scan", scan));
        Plan plan = diff(expected.vertices(), actualV, expected.edges(), actualE);
        return finish(scan ? "FULL_SCAN" : "FULL", dryRun, started, t0, expected, plan);
    }

    /** Частичная сверка: вершины из scope и все рёбра, касающиеся их. */
    public ReconcileReport scope(Set<String> uids, boolean dryRun) {
        Instant started = Instant.now();
        long t0 = System.nanoTime();
        Projection all = projections.forScope(uids);
        Projection expected = all.restrictTo(uids);
        List<Map<String, Object>> actualV = read(GraphScripts.READ_VERTICES, bindings(
                "labels", GraphModel.VERTEX_LABELS, "uids", new ArrayList<>(uids), "scan", false));
        List<Map<String, Object>> actualE = read(GraphScripts.READ_EDGES, bindings(
                "labels", GraphModel.EDGE_LABELS, "vertexLabels", GraphModel.VERTEX_LABELS,
                "uids", new ArrayList<>(uids), "eids", null, "scan", false));
        Plan plan = diff(expected.vertices(), actualV, expected.edges(), actualE);
        addMissingEndpoints(plan, all, uids);
        return finish("SCOPE", dryRun, started, t0, expected, plan);
    }

    /** Сверка рёбер booked для перечисленных заявок (создание, смена статуса, удаление). */
    public ReconcileReport bookings(Set<String> bookingIds, boolean dryRun) {
        Instant started = Instant.now();
        long t0 = System.nanoTime();
        Projection all = projections.forBookings(bookingIds);
        Map<String, EdgeSpec> expectedEdges = new LinkedHashMap<>();
        for (String id : bookingIds) {
            EdgeSpec e = all.edges().get(ProjectionBuilder.eid(GraphModel.BOOKED, id));
            if (e != null) {
                expectedEdges.put(e.eid(), e);
            }
        }
        List<String> eids = bookingIds.stream().map(id -> ProjectionBuilder.eid(GraphModel.BOOKED, id)).toList();
        List<Map<String, Object>> actualE = read(GraphScripts.READ_EDGES, bindings(
                "labels", List.of(GraphModel.BOOKED), "vertexLabels", GraphModel.VERTEX_LABELS,
                "uids", null, "eids", eids, "scan", false));
        Plan plan = diff(Map.of(), List.of(), expectedEdges, actualE);
        addMissingEndpoints(plan, all, Set.of());
        Projection expected = new Projection(Map.of(), expectedEdges, all.dangling().stream()
                .filter(d -> d.startsWith("bookings/")).toList());
        return finish("BOOKINGS", dryRun, started, t0, expected, plan);
    }

    // ------------------------------------------------------------------ diff

    /** План исправлений. */
    private static final class Plan {
        final Map<String, VertexSpec> upsertVertices = new LinkedHashMap<>();
        final Map<String, List<String>> removeKeys = new HashMap<>();
        final Set<String> dropVertexUids = new LinkedHashSet<>();
        final List<Object> dropVertexIds = new ArrayList<>();
        final Map<String, EdgeSpec> upsertEdges = new LinkedHashMap<>();
        final Set<String> dropEdgeEids = new LinkedHashSet<>();
        final List<String> dropEdgeIds = new ArrayList<>();
        final Map<String, Integer> counts = new LinkedHashMap<>();
        final Map<String, Map<String, Integer>> byLabel = new TreeMap<>();
        final List<String> samples = new ArrayList<>();
        int actualVertices;
        int actualEdges;

        void note(String category, String label, String sample) {
            counts.merge(category, 1, Integer::sum);
            byLabel.computeIfAbsent(label, k -> new TreeMap<>()).merge(category, 1, Integer::sum);
            if (samples.size() < MAX_SAMPLES) {
                samples.add(category + ": " + sample);
            }
        }

        boolean isEmpty() {
            return counts.isEmpty();
        }
    }

    @SuppressWarnings("unchecked")
    private static Plan diff(Map<String, VertexSpec> expV, List<Map<String, Object>> actV,
                             Map<String, EdgeSpec> expE, List<Map<String, Object>> actE) {
        Plan plan = new Plan();
        plan.actualVertices = actV.size();
        plan.actualEdges = actE.size();

        // ---- вершины
        Set<String> seenUids = new HashSet<>();
        for (Map<String, Object> row : actV) {
            String uid = (String) row.get("uid");
            String label = (String) row.get("label");
            Map<String, Object> props = (Map<String, Object>) row.get("props");
            if (uid.isEmpty()) {
                plan.dropVertexIds.add(row.get("id"));
                plan.note("orphanVertices", label, label + " id=" + row.get("id"));
                continue;
            }
            if (!seenUids.add(uid)) {
                plan.dropVertexIds.add(row.get("id"));
                plan.note("duplicateVertices", label, uid);
                continue;
            }
            VertexSpec spec = expV.get(uid);
            if (spec == null) {
                plan.dropVertexUids.add(uid);
                plan.note("extraVertices", label, uid);
            } else if (!spec.label().equals(label)) {
                plan.dropVertexUids.add(uid);
                plan.upsertVertices.put(uid, spec);
                plan.note("labelMismatch", spec.label(), uid + " (" + label + ")");
            } else {
                List<String> extraKeys = props.keySet().stream()
                        .filter(k -> !SERVICE_KEYS.contains(k) && !spec.props().containsKey(k)).toList();
                if (!spec.sameAs(props) || !extraKeys.isEmpty()) {
                    plan.upsertVertices.put(uid, spec);
                    if (!extraKeys.isEmpty()) {
                        plan.removeKeys.put(uid, extraKeys);
                    }
                    plan.note("changedVertices", label, uid + " " + changedKeys(spec.props(), props, extraKeys));
                }
            }
        }
        for (VertexSpec spec : expV.values()) {
            if (!seenUids.contains(spec.uid())) {
                plan.upsertVertices.put(spec.uid(), spec);
                plan.note("missingVertices", spec.label(), spec.uid());
            }
        }

        // ---- рёбра
        Set<String> seenEids = new HashSet<>();
        for (Map<String, Object> row : actE) {
            String eid = (String) row.get("eid");
            String label = (String) row.get("label");
            String id = (String) row.get("id");
            String out = (String) row.get("out");
            String in = (String) row.get("in");
            Map<String, Object> props = (Map<String, Object>) row.get("props");
            if (eid.isEmpty()) {
                plan.dropEdgeIds.add(id);
                plan.note("orphanEdges", label, label + " " + out + " -> " + in);
                continue;
            }
            if (!seenEids.add(eid)) {
                // дубликаты: удаляем все копии и записываем ребро заново
                plan.dropEdgeEids.add(eid);
                EdgeSpec spec = expE.get(eid);
                if (spec != null) {
                    plan.upsertEdges.put(eid, spec);
                }
                plan.note("duplicateEdges", label, eid);
                continue;
            }
            EdgeSpec spec = expE.get(eid);
            if (spec == null) {
                plan.dropEdgeEids.add(eid);
                plan.note("extraEdges", label, eid);
            } else {
                List<String> extraKeys = props.keySet().stream()
                        .filter(k -> !SERVICE_KEYS.contains(k) && !spec.props().containsKey(k)).toList();
                boolean vertexRewritten = plan.dropVertexUids.contains(spec.out()) || plan.dropVertexUids.contains(spec.in());
                if (!spec.label().equals(label) || !spec.sameAs(out, in, props) || !extraKeys.isEmpty()
                        || vertexRewritten) {
                    plan.upsertEdges.put(eid, spec);
                    plan.note("changedEdges", spec.label(), eid + (spec.out().equals(out) && spec.in().equals(in)
                            ? " " + changedKeys(spec.props(), props, extraKeys) : " endpoints " + out + " -> " + in));
                }
            }
        }
        for (EdgeSpec spec : expE.values()) {
            if (!seenEids.contains(spec.eid())) {
                plan.upsertEdges.put(spec.eid(), spec);
                plan.note("missingEdges", spec.label(), spec.eid());
            }
        }
        return plan;
    }

    private static String changedKeys(Map<String, Object> expected, Map<String, Object> actual, List<String> extra) {
        List<String> keys = new ArrayList<>();
        expected.forEach((k, v) -> {
            Map<String, Object> one = new HashMap<>();
            one.put(k, v);
            if (!GraphModel.equalProps(one, actual)) {
                keys.add(k);
            }
        });
        keys.addAll(extra.stream().map(k -> "-" + k).toList());
        return keys.toString();
    }

    /** При частичной сверке конец ребра вне scope может отсутствовать в графе — досоздаём его. */
    private void addMissingEndpoints(Plan plan, Projection all, Set<String> scope) {
        Set<String> endpoints = new LinkedHashSet<>();
        for (EdgeSpec e : plan.upsertEdges.values()) {
            for (String uid : List.of(e.out(), e.in())) {
                if (!scope.contains(uid) && !plan.upsertVertices.containsKey(uid)) {
                    endpoints.add(uid);
                }
            }
        }
        if (endpoints.isEmpty()) {
            return;
        }
        Set<String> existing = new HashSet<>();
        for (Result r : graph.script(GraphScripts.EXISTING_UIDS, bindings("uids", new ArrayList<>(endpoints)))) {
            existing.add(r.getString());
        }
        for (String uid : endpoints) {
            if (!existing.contains(uid) && all.vertices().containsKey(uid)) {
                VertexSpec spec = all.vertices().get(uid);
                plan.upsertVertices.put(uid, spec);
                plan.note("missingVertices", spec.label(), uid + " (endpoint)");
            }
        }
    }

    // ------------------------------------------------------------------ apply

    private ReconcileReport finish(String mode, boolean dryRun, Instant started, long t0, Projection expected,
                                   Plan plan) {
        long readMs = (System.nanoTime() - t0) / 1_000_000;
        long t1 = System.nanoTime();
        Map<String, Integer> applied = new LinkedHashMap<>();
        if (!dryRun && !plan.isEmpty()) {
            apply(plan, applied);
        }
        long applyMs = (System.nanoTime() - t1) / 1_000_000;
        List<String> dangling = expected.dangling();
        ReconcileReport report = new ReconcileReport(mode, dryRun, started, readMs, applyMs,
                Map.of("vertices", expected.vertices().size(), "edges", expected.edges().size()),
                Map.of("vertices", plan.actualVertices, "edges", plan.actualEdges),
                plan.counts, plan.byLabel, applied, plan.samples,
                dangling.size(), dangling.stream().limit(MAX_SAMPLES).toList(), plan.isEmpty());
        if (!plan.isEmpty() || mode.startsWith("FULL")) {
            log.atInfo().addKeyValue("event", "graph_reconcile").addKeyValue("mode", mode)
                    .addKeyValue("dryRun", dryRun).addKeyValue("diff", plan.counts)
                    .addKeyValue("readMs", readMs).addKeyValue("applyMs", applyMs)
                    .log("graph reconcile {} finished: {}", mode, plan.isEmpty() ? "consistent" : plan.counts);
        }
        return report;
    }

    private void apply(Plan plan, Map<String, Integer> applied) {
        int batch = graph.properties().writeBatchSize();
        long now = System.currentTimeMillis();
        if (!plan.dropEdgeEids.isEmpty() || !plan.dropEdgeIds.isEmpty()) {
            int n = 0;
            for (List<String> eids : chunks(plan.dropEdgeEids, batch)) {
                n += count(graph.scriptOne(GraphScripts.DROP_EDGES, bindings("eids", eids, "ids", null)));
            }
            for (List<String> ids : chunks(plan.dropEdgeIds, batch)) {
                n += count(graph.scriptOne(GraphScripts.DROP_EDGES, bindings("eids", null, "ids", ids)));
            }
            applied.put("droppedEdges", n);
        }
        if (!plan.dropVertexUids.isEmpty() || !plan.dropVertexIds.isEmpty()) {
            int n = 0;
            for (List<String> uids : chunks(plan.dropVertexUids, batch)) {
                n += count(graph.scriptOne(GraphScripts.DROP_VERTICES, bindings("uids", uids, "ids", null)));
            }
            for (List<Object> ids : chunks(plan.dropVertexIds, batch)) {
                n += count(graph.scriptOne(GraphScripts.DROP_VERTICES, bindings("uids", null, "ids", ids)));
            }
            applied.put("droppedVertices", n);
        }
        if (!plan.upsertVertices.isEmpty()) {
            int n = 0;
            for (List<VertexSpec> part : chunks(plan.upsertVertices.values(), batch)) {
                List<Map<String, Object>> rows = part.stream().map(v -> {
                    Map<String, Object> row = new HashMap<>();
                    row.put("uid", v.uid());
                    row.put("label", v.label());
                    row.put("props", new HashMap<>(v.props()));
                    row.put("remove", plan.removeKeys.getOrDefault(v.uid(), List.of()));
                    return row;
                }).toList();
                n += count(graph.scriptOne(GraphScripts.UPSERT_VERTICES, bindings("rows", rows, "now", now)));
            }
            applied.put("upsertedVertices", n);
        }
        if (!plan.upsertEdges.isEmpty()) {
            int n = 0;
            for (List<EdgeSpec> part : chunks(plan.upsertEdges.values(), batch)) {
                List<Map<String, Object>> rows = part.stream().map(e -> {
                    Map<String, Object> row = new HashMap<>();
                    row.put("eid", e.eid());
                    row.put("label", e.label());
                    row.put("out", e.out());
                    row.put("in", e.in());
                    row.put("props", new HashMap<>(e.props()));
                    return row;
                }).toList();
                n += count(graph.scriptOne(GraphScripts.UPSERT_EDGES, bindings("rows", rows, "now", now)));
            }
            applied.put("upsertedEdges", n);
        }
    }

    // ------------------------------------------------------------------ helpers

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> read(String script, Map<String, Object> bindings) {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (Result r : graph.script(script, bindings)) {
            rows.add((Map<String, Object>) r.getObject());
        }
        return rows;
    }

    static Map<String, Object> bindings(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    private static int count(Object value) {
        return value instanceof Number n ? n.intValue() : 0;
    }

    private static <T> List<List<T>> chunks(Collection<T> items, int size) {
        List<List<T>> result = new ArrayList<>();
        List<T> current = new ArrayList<>(size);
        for (T item : items) {
            current.add(item);
            if (current.size() == size) {
                result.add(current);
                current = new ArrayList<>(size);
            }
        }
        if (!current.isEmpty()) {
            result.add(current);
        }
        return result;
    }
}
