package com.university.booking.graph.projection;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Модель графовой проекции. Граф — производная копия данных MongoDB: каждая вершина и каждое
 * ребро имеют стабильный идентификатор, вычисляемый из исходного документа, поэтому сверку
 * можно делать по ключу, а повторная запись идемпотентна.
 */
public final class GraphModel {

    // ---- типы вершин ----
    public static final String PERSON = "person";
    public static final String ORGANIZATION = "organization";
    public static final String BUILDING = "building";
    public static final String ROOM = "room";
    public static final List<String> VERTEX_LABELS = List.of(PERSON, ORGANIZATION, BUILDING, ROOM);

    // ---- типы направленных рёбер ----
    /** person → organization: человек состоит в организации (role, since). */
    public static final String MEMBER_OF = "member_of";
    /** organization → organization: дочерняя → родительская (права родителя наследуются). */
    public static final String PART_OF = "part_of";
    /** organization → building | room: право бронировать (level, grantedBy). */
    public static final String CAN_ACCESS = "can_access";
    /** building → room: помещение в корпусе (floor); право на корпус распространяется на помещения. */
    public static final String CONTAINS = "contains";
    /** person → room: заявка на бронирование (status, eventDate, organizationId). */
    public static final String BOOKED = "booked";
    public static final List<String> EDGE_LABELS = List.of(MEMBER_OF, PART_OF, CAN_ACCESS, CONTAINS, BOOKED);
    /** Рёбра структуры доступа (без заявок): по ним считается наследование прав. */
    public static final List<String> ACCESS_EDGE_LABELS = List.of(MEMBER_OF, PART_OF, CAN_ACCESS, CONTAINS);

    public static String uid(String label, String id) {
        return label + ":" + id;
    }

    public static String idOf(String uid) {
        return uid.substring(uid.indexOf(':') + 1);
    }

    public static String labelOf(String uid) {
        return uid.substring(0, uid.indexOf(':'));
    }

    /** Вершина: стабильный uid, тип и свойства (null-значения означают «свойства нет»). */
    public record VertexSpec(String uid, String label, Map<String, Object> props) {

        public boolean sameAs(Map<String, Object> actual) {
            return equalProps(props, actual);
        }
    }

    /** Ребро: стабильный eid, тип, концы (uid) и свойства. */
    public record EdgeSpec(String eid, String label, String out, String in, Map<String, Object> props) {

        public boolean sameAs(String actualOut, String actualIn, Map<String, Object> actual) {
            return out.equals(actualOut) && in.equals(actualIn) && equalProps(props, actual);
        }
    }

    /** Сравнение свойств: ключи с null в ожидаемом наборе должны отсутствовать в графе. */
    public static boolean equalProps(Map<String, Object> expected, Map<String, Object> actual) {
        for (Map.Entry<String, Object> e : expected.entrySet()) {
            Object a = actual.get(e.getKey());
            Object x = e.getValue();
            if (x == null ? a != null : !Objects.equals(normalize(x), normalize(a))) {
                return false;
            }
        }
        return true;
    }

    private static Object normalize(Object value) {
        return value instanceof Number n && !(value instanceof Double || value instanceof Float) ? n.longValue() : value;
    }

    private GraphModel() {
    }
}
