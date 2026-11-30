package com.university.booking.graph.projection;

import com.university.booking.enums.GrantTarget;
import com.university.booking.graph.projection.GraphModel.EdgeSpec;
import com.university.booking.graph.projection.GraphModel.VertexSpec;
import com.university.booking.model.AccessGrant;
import com.university.booking.model.Building;
import com.university.booking.model.Membership;
import com.university.booking.model.Organization;
import com.university.booking.model.Person;
import com.university.booking.model.Room;
import lombok.RequiredArgsConstructor;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.university.booking.graph.projection.GraphModel.BOOKED;
import static com.university.booking.graph.projection.GraphModel.BUILDING;
import static com.university.booking.graph.projection.GraphModel.CAN_ACCESS;
import static com.university.booking.graph.projection.GraphModel.CONTAINS;
import static com.university.booking.graph.projection.GraphModel.MEMBER_OF;
import static com.university.booking.graph.projection.GraphModel.ORGANIZATION;
import static com.university.booking.graph.projection.GraphModel.PART_OF;
import static com.university.booking.graph.projection.GraphModel.PERSON;
import static com.university.booking.graph.projection.GraphModel.ROOM;
import static com.university.booking.graph.projection.GraphModel.uid;

/**
 * Строит ожидаемый граф из исходного хранилища (MongoDB). Это «эталон», с которым сверяется
 * JanusGraph.
 *
 * <p>Небольшие коллекции (persons, organizations, rooms) читаются целиком. Заявки (их могут быть
 * десятки тысяч) при частичной сверке читаются только для затронутых людей и помещений.
 * Ссылки на несуществующие объекты (членство в удалённой организации, право на удалённое
 * помещение, заявка удалённого человека) в граф не попадают и попадают в отчёт как «висячие».
 */
@Component
@RequiredArgsConstructor
public class ProjectionBuilder {

    private final MongoTemplate mongo;

    /** Ожидаемый граф. */
    public record Projection(Map<String, VertexSpec> vertices, Map<String, EdgeSpec> edges,
                             List<String> dangling) {

        /** Оставить только вершины из scope и рёбра, у которых хотя бы один конец в scope. */
        public Projection restrictTo(Set<String> scope) {
            Map<String, EdgeSpec> e = edges.values().stream()
                    .filter(x -> scope.contains(x.out()) || scope.contains(x.in()))
                    .collect(Collectors.toMap(EdgeSpec::eid, x -> x, (a, b) -> a, LinkedHashMap::new));
            Map<String, VertexSpec> v = new LinkedHashMap<>();
            vertices.forEach((uid, spec) -> {
                if (scope.contains(uid)) {
                    v.put(uid, spec);
                }
            });
            return new Projection(v, e, dangling);
        }
    }

    public Projection full() {
        return build(null);
    }

    /**
     * Проекция для частичной сверки: все вершины и рёбра структуры, а заявки — только людей и
     * помещений из scope. Сверяющий сам сужает её через {@link Projection#restrictTo}; полная
     * карта вершин нужна, чтобы досоздать отсутствующий конец ребра.
     */
    public Projection forScope(Set<String> scope) {
        return build(scope, null);
    }

    /** Структура (без заявок) плюс рёбра booked только для перечисленных заявок. */
    public Projection forBookings(Collection<String> bookingIds) {
        return build(Set.of(), bookingIds);
    }

    private Projection build(Set<String> scope) {
        return build(scope, null);
    }

    private Projection build(Set<String> scope, Collection<String> bookingIds) {
        Map<String, VertexSpec> vertices = new LinkedHashMap<>();
        Map<String, EdgeSpec> edges = new LinkedHashMap<>();
        List<String> dangling = new ArrayList<>();

        List<Organization> organizations = mongo.findAll(Organization.class);
        List<Room> rooms = mongo.findAll(Room.class);
        List<Person> persons = mongo.findAll(Person.class);
        Map<String, Organization> orgById = organizations.stream()
                .collect(Collectors.toMap(Organization::getId, o -> o));
        Map<String, Room> roomById = rooms.stream().collect(Collectors.toMap(Room::getId, r -> r));
        Set<String> personIds = persons.stream().map(Person::getIsuId).collect(Collectors.toSet());
        Map<String, Building> buildings = new HashMap<>();

        for (Room room : rooms) {
            Building b = Building.of(room);
            buildings.putIfAbsent(b.id(), b);
            Integer floor = Building.floorOf(room).orElse(null);
            put(vertices, new VertexSpec(uid(ROOM, room.getId()), ROOM, props(
                    "name", room.getName(), "roomType", room.getType() == null ? null : room.getType().name(),
                    "capacity", room.getCapacity(), "teacherOnly", room.isTeacherOnly(), "floor", floor)));
            put(edges, new EdgeSpec(eid(CONTAINS, b.id(), room.getId()), CONTAINS,
                    uid(BUILDING, b.id()), uid(ROOM, room.getId()), props("floor", floor)));
        }
        for (Building b : buildings.values()) {
            put(vertices, new VertexSpec(uid(BUILDING, b.id()), BUILDING, props("name", b.name())));
        }

        for (Organization org : organizations) {
            put(vertices, new VertexSpec(uid(ORGANIZATION, org.getId()), ORGANIZATION, props(
                    "name", org.getName(), "type", org.getType() == null ? null : org.getType().name(),
                    "active", org.isActive())));
            if (org.getParentId() != null) {
                if (orgById.containsKey(org.getParentId())) {
                    put(edges, new EdgeSpec(eid(PART_OF, org.getId(), org.getParentId()), PART_OF,
                            uid(ORGANIZATION, org.getId()), uid(ORGANIZATION, org.getParentId()),
                            props("parentType", orgById.get(org.getParentId()).getType().name())));
                } else {
                    dangling.add("organizations/" + org.getId() + ".parentId -> " + org.getParentId());
                }
            }
            for (AccessGrant g : nullSafe(org.getGrants())) {
                boolean exists = g.getTargetType() == GrantTarget.BUILDING
                        ? buildings.containsKey(g.getTargetId())
                        : roomById.containsKey(g.getTargetId());
                if (!exists) {
                    dangling.add("organizations/" + org.getId() + ".grants -> " + g.getTargetType() + ":"
                            + g.getTargetId());
                    continue;
                }
                String target = g.getTargetType() == GrantTarget.BUILDING
                        ? uid(BUILDING, g.getTargetId()) : uid(ROOM, g.getTargetId());
                put(edges, new EdgeSpec(eid(CAN_ACCESS, org.getId(), GraphModel.labelOf(target), g.getTargetId()),
                        CAN_ACCESS, uid(ORGANIZATION, org.getId()), target,
                        props("level", g.getLevel().name(), "grantedBy", g.getGrantedBy())));
            }
        }

        for (Person p : persons) {
            put(vertices, new VertexSpec(uid(PERSON, p.getIsuId()), PERSON, props(
                    "name", personName(p), "role", p.getRole() == null ? null : p.getRole().name())));
            for (Membership m : nullSafe(p.getMemberships())) {
                if (!orgById.containsKey(m.getOrganizationId())) {
                    dangling.add("persons/" + p.getIsuId() + ".memberships -> " + m.getOrganizationId());
                    continue;
                }
                put(edges, new EdgeSpec(eid(MEMBER_OF, p.getIsuId(), m.getOrganizationId()), MEMBER_OF,
                        uid(PERSON, p.getIsuId()), uid(ORGANIZATION, m.getOrganizationId()),
                        props("role", m.getRole() == null ? null : m.getRole().name(),
                                "since", m.getSince() == null ? null : m.getSince().toString())));
            }
        }

        forEachBooking(scope, bookingIds, b -> {
            String personId = b.getString("personId");
            String roomId = b.getString("roomId");
            String bookingId = String.valueOf(b.get("_id"));
            if (!personIds.contains(personId) || !roomById.containsKey(roomId)) {
                dangling.add("bookings/" + bookingId + " -> person " + personId + ", room " + roomId);
                return;
            }
            Object date = b.get("eventDate");
            put(edges, new EdgeSpec(eid(BOOKED, bookingId), BOOKED, uid(PERSON, personId), uid(ROOM, roomId),
                    props("status", b.getString("status"),
                            "eventDate", date == null ? null : toIsoDate(date),
                            "organizationId", b.getString("organizationId"))));
        });
        return new Projection(vertices, edges, dangling);
    }

    private void forEachBooking(Set<String> scope, Collection<String> bookingIds, Consumer<Document> action) {
        Query query = new Query();
        if (bookingIds != null) {
            if (bookingIds.isEmpty()) {
                return;
            }
            // Spring Data хранит String-id, похожий на ObjectId, как ObjectId
            List<Object> ids = new ArrayList<>();
            for (String id : bookingIds) {
                ids.add(id);
                if (ObjectId.isValid(id)) {
                    ids.add(new ObjectId(id));
                }
            }
            query.addCriteria(Criteria.where("_id").in(ids));
        } else if (scope != null) {
            List<String> persons = idsWithLabel(scope, PERSON);
            List<String> rooms = idsWithLabel(scope, ROOM);
            if (persons.isEmpty() && rooms.isEmpty()) {
                return;
            }
            query.addCriteria(new Criteria().orOperator(
                    Criteria.where("personId").in(persons), Criteria.where("roomId").in(rooms)));
        }
        query.fields().include("_id", "personId", "roomId", "status", "eventDate", "organizationId");
        mongo.getCollection("bookings").find(query.getQueryObject())
                .projection(query.getFieldsObject())
                .batchSize(5000)
                .forEach(action::accept);
    }

    private static List<String> idsWithLabel(Collection<String> uids, String label) {
        return uids.stream().filter(u -> u.startsWith(label + ":")).map(GraphModel::idOf).toList();
    }

    private static String toIsoDate(Object value) {
        if (value instanceof java.util.Date d) {
            return d.toInstant().atZone(java.time.ZoneOffset.UTC).toLocalDate().toString();
        }
        return String.valueOf(value);
    }

    public static String eid(String label, String... parts) {
        return label + ":" + String.join(":", parts);
    }

    private static String personName(Person p) {
        String first = p.getFirstName() == null || p.getFirstName().isBlank() ? "" : " " + p.getFirstName();
        return (p.getLastName() == null ? "" : p.getLastName()) + first;
    }

    private static Map<String, Object> props(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    private static <T> List<T> nullSafe(List<T> list) {
        return list == null ? List.of() : list;
    }

    private static void put(Map<String, VertexSpec> map, VertexSpec v) {
        map.put(v.uid(), v);
    }

    private static void put(Map<String, EdgeSpec> map, EdgeSpec e) {
        map.put(e.eid(), e);
    }
}
