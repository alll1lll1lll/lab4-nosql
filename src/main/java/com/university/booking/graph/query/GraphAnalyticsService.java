package com.university.booking.graph.query;

import com.university.booking.exception.ValidationException;
import com.university.booking.graph.GraphConnector;
import com.university.booking.graph.GraphSchema;
import com.university.booking.graph.projection.GraphModel;
import lombok.RequiredArgsConstructor;
import org.apache.tinkerpop.gremlin.driver.Result;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * OLAP-алгоритм (связные компоненты через GraphComputer), profile() и описание схемы.
 * Выполняется Groovy-скриптами на сервере: GraphComputer и TraversalMetrics удобнее
 * разобрать там и вернуть простую Map.
 */
@Service
@RequiredArgsConstructor
public class GraphAnalyticsService {

    /**
     * Связные компоненты (слабые: направление рёбер игнорируется) — ConnectedComponentVertexProgram
     * на FulgoraGraphComputer (встроенный OLAP JanusGraph, graph.compute()). vertices()/edges()
     * ограничивают подграф: только вершины предметной области и выбранные типы рёбер. Программа
     * запускается напрямую, а не через g.withComputer(): тогда нужен лишь один вычисляемый ключ
     * 'component' (при schema.default=none каждый ключ должен быть объявлен в схеме).
     */
    static final String CONNECTED_COMPONENTS = """
            import org.apache.tinkerpop.gremlin.process.computer.clustering.connected.ConnectedComponentVertexProgram
            def el = edgeLabels as String[]
            def program = ConnectedComponentVertexProgram.build()
                .edges(__.bothE(el).asAdmin())
                .property('component')
                .create(graph)
            def result = graph.compute()
                .vertices(__.hasLabel(within(labels)))
                .edges(__.bothE(el))
                .program(program)
                .submit().get()
            result.graph().traversal().V().hasLabel(within(labels))
              .project('uid', 'label', 'component')
                .by(coalesce(values('uid'), constant('')))
                .by(label())
                .by(values('component'))
              .toList()
            """;


    /** Выполнить один из фиксированных обходов с profile() и вернуть метрики шагов. */
    static final String PROFILE = """
            import java.util.concurrent.TimeUnit
            def toMap
            toMap = { m -> [name: m.getName(),
                            ms: m.getDuration(TimeUnit.MICROSECONDS) / 1000.0,
                            elements: m.getCount('elementCount'),
                            traversers: m.getCount('traverserCount'),
                            annotations: m.getAnnotations().collectEntries { k, v -> [(k): String.valueOf(v)] },
                            nested: m.getNested().collect { toMap(it) }] }
            def t
            switch (kind) {
              case 'uid':     t = g.V().has('uid', arg); break
              case 'name':    t = g.V().has('name', arg); break
              case 'text':    t = g.V().has('name', textContains(arg)); break
              case 'capacity': t = g.V().hasLabel('room').has('capacity', gte(arg as Integer)); break
              case 'floor':   t = g.V().hasLabel('room').has('floor', gte(arg as Integer)); break
              case 'role':    t = g.V().hasLabel('person').has('role', arg).count(); break
              case 'eid':     t = g.E().has('eid', arg); break
              case 'depth1':  t = g.V().has('uid', arg).both().dedup().count(); break
              case 'depth2':  t = g.V().has('uid', arg).both().both().dedup().count(); break
              case 'bookedByDate': t = g.V().has('uid', arg).outE('booked').has('eventDate', gte(from)).count(); break
              case 'deep':    t = g.V().has('exp_node', 'expRun', arg).has('expNo', startNo)
                                   .repeat(out('exp_link').dedup().barrier()).emit().times(depth).count(); break
              default: throw new IllegalArgumentException('unknown kind ' + kind)
            }
            def metrics = t.profile().next()
            // Map оборачивается в список: Gremlin Server разворачивает Map верхнего уровня на записи
            [[kind: kind, totalMs: metrics.getDuration(TimeUnit.MICROSECONDS) / 1000.0,
              steps: metrics.getMetrics().collect { toMap(it) }]]
            """;

    /** Поиск по mixed-индексу byText: полнотекст по name, точное roomType, диапазон capacity. */
    static final String SEARCH = """
            def t = g.V()
            if (vertexLabel) { t = t.hasLabel(vertexLabel) }
            if (text) { t = t.has('name', textContains(text)) }
            if (roomType) { t = t.has('roomType', roomType) }
            if (minCapacity != null) { t = t.has('capacity', gte(minCapacity)) }
            t.limit(limit)
              .project('uid', 'label', 'name', 'capacity', 'roomType')
                .by(coalesce(values('uid'), constant('')))
                .by(label())
                .by(coalesce(values('name'), constant('')))
                .by(coalesce(values('capacity'), constant(-1)))
                .by(coalesce(values('roomType'), constant('')))
              .toList()
            """;

    static final String STATS = """
            [[vertices: g.V().groupCount().by(label()).next().collectEntries { k, v -> [(k): v] },
              edges: g.E().groupCount().by(label()).next().collectEntries { k, v -> [(k): v] }]]
            """;

    private final GraphConnector graph;

    // ================================================================== компоненты

    public record Component(String id, int size, Map<String, Integer> byLabel, List<String> sample) {
    }

    public record ComponentsResponse(String edges, List<String> edgeLabels, int vertices, int components,
                                     int singletons, Map<Integer, Integer> sizeHistogram, List<Component> top,
                                     long elapsedMs) {
    }

    /**
     * @param edges "access" — только структура прав (member_of, part_of, can_access, contains):
     *              показывает «острова» прав (организация без родителя, люди без членства);
     *              "all" — вместе с заявками booked.
     */
    public ComponentsResponse components(String edges, int top) {
        List<String> edgeLabels = switch (edges == null ? "access" : edges) {
            case "access" -> GraphModel.ACCESS_EDGE_LABELS;
            case "all" -> GraphModel.EDGE_LABELS;
            default -> throw new ValidationException("edges: access | all");
        };
        long t0 = System.nanoTime();
        Map<String, Object> bindings = new HashMap<>();
        bindings.put("labels", GraphModel.VERTEX_LABELS);
        bindings.put("edgeLabels", edgeLabels);
        Map<String, List<String[]>> byComponent = new HashMap<>();
        for (Result r : graph.script(CONNECTED_COMPONENTS, bindings)) {
            Map<String, Object> row = GraphQueryService.asMap(r.getObject());
            byComponent.computeIfAbsent(String.valueOf(row.get("component")), k -> new ArrayList<>())
                    .add(new String[]{(String) row.get("uid"), (String) row.get("label")});
        }
        List<Component> all = new ArrayList<>();
        Map<Integer, Integer> histogram = new TreeMap<>();
        int vertices = 0;
        for (Map.Entry<String, List<String[]>> e : byComponent.entrySet()) {
            List<String[]> members = e.getValue();
            vertices += members.size();
            histogram.merge(bucket(members.size()), 1, Integer::sum);
            Map<String, Integer> byLabel = new TreeMap<>();
            members.forEach(m -> byLabel.merge(m[1], 1, Integer::sum));
            List<String> sample = members.stream()
                    .sorted(Comparator.comparingInt((String[] m) -> labelRank(m[1])).thenComparing(m -> m[0]))
                    .limit(12).map(m -> m[0]).toList();
            String id = members.stream()
                    .filter(m -> m[1].equals(GraphModel.ORGANIZATION))
                    .map(m -> m[0]).sorted().findFirst().orElse(sample.getFirst());
            all.add(new Component(id, members.size(), byLabel, sample));
        }
        all.sort(Comparator.comparingInt(Component::size).reversed().thenComparing(Component::id));
        int singletons = (int) all.stream().filter(c -> c.size() == 1).count();
        return new ComponentsResponse(edges, edgeLabels, vertices, all.size(), singletons, histogram,
                all.stream().limit(top).toList(), (System.nanoTime() - t0) / 1_000_000);
    }

    private static int bucket(int size) {
        int b = 1;
        while (b < size) {
            b *= 10;
        }
        return b;
    }

    private static int labelRank(String label) {
        int i = List.of(GraphModel.ORGANIZATION, GraphModel.BUILDING, GraphModel.ROOM, GraphModel.PERSON)
                .indexOf(label);
        return i < 0 ? 9 : i;
    }

    // ================================================================== profile

    /** profile() одного обхода: kind из фиксированного списка (см. PROFILE). */
    public Map<String, Object> profile(String kind, Map<String, Object> params) {
        Map<String, Object> bindings = new HashMap<>(params);
        bindings.put("kind", kind);
        bindings.putIfAbsent("from", "");
        bindings.putIfAbsent("startNo", 0L);
        bindings.putIfAbsent("depth", 1);
        Map<String, Object> raw = GraphQueryService.asMap(graph.scriptOne(PROFILE, bindings));
        Map<String, Object> result = new LinkedHashMap<>(raw);
        result.put("indexes", collectIndexInfo(raw));
        return result;
    }

    /**
     * Сравнение планов: точечный поиск по индексу byUid против поиска по неиндексированному name
     * (полный скан), индекс personsByRole, индекс рёбер edgesByEid, vertex-centric индекс
     * bookedByDate и обходы глубины 1 и 2.
     */
    public Map<String, Object> compare(String uid, String name, String eid, String role, String fromDate) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("uid (byUid)", profile("uid", Map.of("arg", uid)));
        if (name != null && !name.isBlank()) {
            result.put("name = (TEXT не поддерживает равенство: полный скан)", profile("name", Map.of("arg", name)));
            String word = name.trim().split("\\s+")[0];
            result.put("name textContains (mixed byText)", profile("text", Map.of("arg", word)));
        }
        result.put("role (personsByRole)", profile("role", Map.of("arg", role)));
        if (eid != null && !eid.isBlank()) {
            result.put("eid (edgesByEid)", profile("eid", Map.of("arg", eid)));
        }
        result.put("room capacity >= 100 (mixed byText)", profile("capacity", Map.of("arg", "100")));
        result.put("room floor >= 3 (без индекса: скан)", profile("floor", Map.of("arg", "3")));
        result.put("depth1", profile("depth1", Map.of("arg", uid)));
        result.put("depth2", profile("depth2", Map.of("arg", uid)));
        if (fromDate != null) {
            result.put("booked eventDate>= (bookedByDate)", profile("bookedByDate",
                    Map.of("arg", uid, "from", fromDate)));
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> collectIndexInfo(Map<String, Object> raw) {
        List<Map<String, Object>> found = new ArrayList<>();
        Object steps = raw.get("steps");
        if (steps instanceof List<?> list) {
            for (Object s : list) {
                walk((Map<String, Object>) s, found);
            }
        }
        return found;
    }

    @SuppressWarnings("unchecked")
    private static void walk(Map<String, Object> metric, List<Map<String, Object>> found) {
        Map<String, Object> ann = (Map<String, Object>) metric.getOrDefault("annotations", Map.of());
        if (ann.containsKey("index") || ann.containsKey("fullscan") || ann.containsKey("condition")) {
            Map<String, Object> info = new LinkedHashMap<>();
            info.put("step", metric.get("name"));
            info.put("ms", metric.get("ms"));
            info.putAll(ann);
            found.add(info);
        }
        Object nested = metric.get("nested");
        if (nested instanceof List<?> list) {
            for (Object n : list) {
                walk((Map<String, Object>) n, found);
            }
        }
    }

    // ================================================================== поиск (mixed)

    public Map<String, Object> search(String text, String label, String roomType, Integer minCapacity, int limit) {
        if ((text == null || text.isBlank()) && roomType == null && minCapacity == null) {
            throw new ValidationException("Нужен хотя бы один из параметров: text, roomType, minCapacity");
        }
        if (label != null && !GraphModel.VERTEX_LABELS.contains(label)) {
            throw new ValidationException("label: " + GraphModel.VERTEX_LABELS);
        }
        Map<String, Object> b = new HashMap<>();
        b.put("text", text == null || text.isBlank() ? null : text.trim());
        b.put("vertexLabel", label);
        b.put("roomType", roomType);
        b.put("minCapacity", minCapacity);
        b.put("limit", Math.max(1, Math.min(limit, 500)));
        long t0 = System.nanoTime();
        List<Object> items = new ArrayList<>();
        for (Result r : graph.script(SEARCH, b)) {
            items.add(r.getObject());
        }
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("index", "byText (mixed, Elasticsearch)");
        result.put("count", items.size());
        result.put("elapsedMs", (System.nanoTime() - t0) / 1_000_000);
        result.put("items", items);
        return result;
    }

    // ================================================================== схема

    public Map<String, Object> schema() {
        Map<String, Object> result = new LinkedHashMap<>(GraphQueryService.asMap(
                graph.scriptOne(GraphSchema.DESCRIBE, Map.of())));
        result.put("counts", graph.scriptOne(STATS, Map.of()));
        return result;
    }
}
