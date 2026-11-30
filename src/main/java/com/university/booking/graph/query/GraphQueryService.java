package com.university.booking.graph.query;

import com.university.booking.exception.ResourceNotFoundException;
import com.university.booking.exception.ValidationException;
import com.university.booking.graph.GraphConnector;
import com.university.booking.graph.projection.GraphModel;
import lombok.RequiredArgsConstructor;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.Direction;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.tinkerpop.gremlin.process.traversal.P.within;
import static org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__.coalesce;
import static org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__.constant;
import static org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__.inV;
import static org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__.label;
import static org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__.outV;
import static org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__.select;
import static org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__.values;

/**
 * OLTP-обходы графа (Gremlin bytecode через удалённый GraphTraversalSource).
 */
@Service
@RequiredArgsConstructor
public class GraphQueryService {

    private static final List<String> LEVEL_ORDER = List.of("MANAGE", "BOOK");

    private final GraphConnector graph;

    // ================================================================== соседи

    public record VertexInfo(String uid, String label, String name) {
    }

    /** Сосед: вершина, глубина и ребро, по которому до неё дошли впервые. */
    public record Neighbor(String uid, String label, String name, int depth, String viaEdge, String viaEid,
                           String from) {
    }

    public record Level(int depth, int edgesTraversed, int newVertices, Map<String, Integer> byLabel,
                       List<Neighbor> items, boolean truncated) {
    }

    public record NeighborsResponse(VertexInfo start, int depth, String direction, List<String> edgeLabels,
                                    List<Level> levels, int totalVertices, int totalEdges, long elapsedMs) {
    }

    /**
     * Соседи на глубине 1 и 2 (до 3). Обход идёт по уровням: на каждом шаге из текущего фронта
     * берутся инцидентные рёбра заданных типов и направления, новые вершины становятся фронтом.
     * Вершина учитывается на минимальной глубине, на которой встретилась (как в BFS).
     */
    public NeighborsResponse neighbors(String uid, int depth, String direction, List<String> edgeLabels, int limit) {
        if (depth < 1 || depth > 3) {
            throw new ValidationException("depth должен быть 1, 2 или 3");
        }
        Direction dir = switch (direction == null ? "both" : direction.toLowerCase()) {
            case "out" -> Direction.OUT;
            case "in" -> Direction.IN;
            case "both" -> Direction.BOTH;
            default -> throw new ValidationException("direction: out | in | both");
        };
        List<String> labels = edgeLabels == null || edgeLabels.isEmpty() ? GraphModel.EDGE_LABELS : edgeLabels;
        for (String l : labels) {
            if (!GraphModel.EDGE_LABELS.contains(l)) {
                throw new ValidationException("Неизвестный тип ребра: " + l + ", допустимы " + GraphModel.EDGE_LABELS);
            }
        }
        long t0 = System.nanoTime();
        VertexInfo start = vertex(uid);
        GraphTraversalSource g = graph.g();
        String[] labelArr = labels.toArray(String[]::new);

        Set<String> visited = new LinkedHashSet<>(List.of(uid));
        Set<String> frontier = Set.of(uid);
        List<Level> levels = new ArrayList<>();
        int totalEdges = 0;
        for (int d = 1; d <= depth && !frontier.isEmpty(); d++) {
            List<Map<String, Object>> edges = g.V().has("uid", within(frontier))
                    .toE(dir, labelArr)
                    .<Object>project("label", "eid", "out", "in")
                    .by(label()).by(coalesce(values("eid"), constant("")))
                    .by(outV().values("uid")).by(inV().values("uid"))
                    .toList().stream().map(GraphQueryService::asMap).toList();
            totalEdges += edges.size();
            Map<String, Neighbor> found = new LinkedHashMap<>();
            for (Map<String, Object> e : edges) {
                String out = (String) e.get("out");
                String in = (String) e.get("in");
                String from = frontier.contains(out) && dir != Direction.IN ? out : in;
                String other = from.equals(out) ? in : out;
                if (!visited.contains(other) && !found.containsKey(other)) {
                    found.put(other, new Neighbor(other, null, null, d, (String) e.get("label"),
                            (String) e.get("eid"), from));
                }
            }
            visited.addAll(found.keySet());
            Map<String, VertexInfo> info = vertices(found.keySet());
            Map<String, Integer> byLabel = new LinkedHashMap<>();
            List<Neighbor> items = new ArrayList<>();
            for (Neighbor n : found.values()) {
                VertexInfo vi = info.get(n.uid());
                String label = vi == null ? GraphModel.labelOf(n.uid()) : vi.label();
                byLabel.merge(label, 1, Integer::sum);
                if (items.size() < limit) {
                    items.add(new Neighbor(n.uid(), label, vi == null ? null : vi.name(), d, n.viaEdge(),
                            n.viaEid(), n.from()));
                }
            }
            levels.add(new Level(d, edges.size(), found.size(), byLabel, items, found.size() > limit));
            frontier = found.keySet();
        }
        return new NeighborsResponse(start, depth, dir.name().toLowerCase(), labels, levels, visited.size() - 1,
                totalEdges, (System.nanoTime() - t0) / 1_000_000);
    }

    // ================================================================== наследование прав

    public record AccessPath(String member, List<String> orgChain, String grantTarget, String level,
                             String explanation) {
    }

    public record RoomAccess(String room, String name, String level, boolean teacherOnly, boolean allowed,
                             String reason, List<AccessPath> paths) {
    }

    public record AccessResponse(VertexInfo person, String role, List<String> memberships, int roomsReachable,
                                 int roomsAllowed, List<RoomAccess> rooms, long elapsedMs) {
    }

    /**
     * Какие помещения доступны человеку по наследованию прав:
     * person -member_of-> org (-part_of-> родитель)* -can_access-> building -contains-> room
     * или ... -can_access-> room. Права родительской организации действуют для всех дочерних;
     * право на корпус — для всех его помещений. Помещения teacherOnly студенту недоступны,
     * администратору доступно всё.
     */
    public AccessResponse access(String personId, String onlyRoomId) {
        long t0 = System.nanoTime();
        String personUid = GraphModel.uid(GraphModel.PERSON, personId);
        VertexInfo person = vertex(personUid);
        GraphTraversalSource g = graph.g();
        String role = String.valueOf(g.V().has("uid", personUid).values("role").tryNext().orElse(""));
        List<String> memberships = g.V().has("uid", personUid).out(GraphModel.MEMBER_OF).<String>values("uid").toList();

        List<Map<String, Object>> rows = g.V().has("uid", personUid)
                .out(GraphModel.MEMBER_OF).as("member")
                .emit().repeat(__.out(GraphModel.PART_OF).simplePath()).as("holder")
                .outE(GraphModel.CAN_ACCESS).as("grant").inV().as("target")
                .union(__.hasLabel(GraphModel.ROOM), __.out(GraphModel.CONTAINS))
                .<Object>project("room", "name", "teacherOnly", "member", "holder", "level", "target")
                .by(values("uid"))
                .by(coalesce(values("name"), constant("")))
                .by(coalesce(values("teacherOnly"), constant(false)))
                .by(select("member").values("uid"))
                .by(select("holder").values("uid"))
                .by(select("grant").values("level"))
                .by(select("target").values("uid"))
                .toList().stream().map(GraphQueryService::asMap).toList();

        Map<String, String> parents = organizationParents();
        Map<String, RoomAccessBuilder> rooms = new LinkedHashMap<>();
        for (Map<String, Object> r : rows) {
            String room = (String) r.get("room");
            if (onlyRoomId != null && !room.equals(GraphModel.uid(GraphModel.ROOM, onlyRoomId))) {
                continue;
            }
            List<String> chain = chain((String) r.get("member"), (String) r.get("holder"), parents);
            String level = (String) r.get("level");
            String target = (String) r.get("target");
            String explanation = personUid + " -member_of-> " + String.join(" -part_of-> ", chain)
                    + " -can_access(" + level + ")-> " + target
                    + (target.equals(room) ? "" : " -contains-> " + room);
            rooms.computeIfAbsent(room, k -> new RoomAccessBuilder(room, (String) r.get("name"),
                            Boolean.TRUE.equals(r.get("teacherOnly"))))
                    .add(new AccessPath((String) r.get("member"), chain, target, level, explanation));
        }
        boolean admin = "ADMIN".equals(role);
        if (admin) {
            List<Map<String, Object>> all = g.V().hasLabel(GraphModel.ROOM)
                    .<Object>project("uid", "name", "teacherOnly")
                    .by(values("uid")).by(coalesce(values("name"), constant("")))
                    .by(coalesce(values("teacherOnly"), constant(false)))
                    .toList().stream().map(GraphQueryService::asMap).toList();
            for (Map<String, Object> r : all) {
                String room = (String) r.get("uid");
                if (onlyRoomId == null || room.equals(GraphModel.uid(GraphModel.ROOM, onlyRoomId))) {
                    rooms.computeIfAbsent(room, k -> new RoomAccessBuilder(room, (String) r.get("name"),
                            Boolean.TRUE.equals(r.get("teacherOnly"))));
                }
            }
        }
        List<RoomAccess> result = rooms.values().stream().map(b -> b.build(role, admin))
                .sorted((a, b) -> a.room().compareTo(b.room())).toList();
        if (onlyRoomId != null && result.isEmpty()) {
            vertex(GraphModel.uid(GraphModel.ROOM, onlyRoomId));
            result = List.of(new RoomAccess(GraphModel.uid(GraphModel.ROOM, onlyRoomId), null, null, false, false,
                    "нет цепочки member_of → part_of* → can_access до помещения", List.of()));
        }
        int allowed = (int) result.stream().filter(RoomAccess::allowed).count();
        return new AccessResponse(person, role, memberships, rooms.size(), allowed, result,
                (System.nanoTime() - t0) / 1_000_000);
    }

    private static final class RoomAccessBuilder {
        final String room;
        final String name;
        final boolean teacherOnly;
        final List<AccessPath> paths = new ArrayList<>();

        RoomAccessBuilder(String room, String name, boolean teacherOnly) {
            this.room = room;
            this.name = name;
            this.teacherOnly = teacherOnly;
        }

        void add(AccessPath p) {
            paths.add(p);
        }

        RoomAccess build(String role, boolean admin) {
            List<AccessPath> sorted = paths.stream()
                    .sorted((a, b) -> a.level().equals(b.level())
                            ? Integer.compare(a.orgChain().size(), b.orgChain().size())
                            : Integer.compare(LEVEL_ORDER.indexOf(a.level()), LEVEL_ORDER.indexOf(b.level())))
                    .toList();
            String level = sorted.isEmpty() ? (admin ? "MANAGE" : null) : sorted.getFirst().level();
            boolean allowed;
            String reason;
            if (admin) {
                allowed = true;
                reason = "администратор";
            } else if (teacherOnly && "STUDENT".equals(role)) {
                allowed = false;
                reason = "помещение только для преподавателей";
            } else {
                allowed = true;
                reason = sorted.getFirst().orgChain().size() > 1 ? "унаследовано от родительской организации"
                        : "право организации";
            }
            return new RoomAccess(room, name, level, teacherOnly, allowed, reason, sorted);
        }
    }

    private Map<String, String> organizationParents() {
        Map<String, String> parents = new HashMap<>();
        graph.g().V().hasLabel(GraphModel.ORGANIZATION)
                .<Object>project("uid", "parent")
                .by(values("uid")).by(coalesce(__.out(GraphModel.PART_OF).values("uid"), constant("")))
                .toList().forEach(m -> {
                    Map<String, Object> row = asMap(m);
                    parents.put((String) row.get("uid"), (String) row.get("parent"));
                });
        return parents;
    }

    private static List<String> chain(String member, String holder, Map<String, String> parents) {
        List<String> chain = new ArrayList<>(List.of(member));
        String cur = member;
        while (!cur.equals(holder) && chain.size() < 32) {
            cur = parents.getOrDefault(cur, "");
            if (cur.isEmpty()) {
                break;
            }
            chain.add(cur);
        }
        return chain;
    }

    // ================================================================== общие

    public VertexInfo vertex(String uid) {
        if (uid == null || !uid.contains(":")) {
            throw new ValidationException("uid вершины в формате <тип>:<id>, например person:100000");
        }
        VertexInfo v = vertices(List.of(uid)).get(uid);
        if (v == null) {
            throw new ResourceNotFoundException("вершина графа " + uid);
        }
        return v;
    }

    private Map<String, VertexInfo> vertices(Collection<String> uids) {
        Map<String, VertexInfo> result = new HashMap<>();
        if (uids.isEmpty()) {
            return result;
        }
        graph.g().V().has("uid", within(uids))
                .<Object>project("uid", "label", "name")
                .by(values("uid")).by(label()).by(coalesce(values("name"), constant("")))
                .toList().forEach(m -> {
                    Map<String, Object> row = asMap(m);
                    result.put((String) row.get("uid"), new VertexInfo((String) row.get("uid"),
                            (String) row.get("label"), (String) row.get("name")));
                });
        return result;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> asMap(Object value) {
        return (Map<String, Object>) value;
    }
}
