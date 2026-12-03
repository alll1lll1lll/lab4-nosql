package com.university.booking.graph.projection;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class GraphModel {

    public static final String PERSON = "person";
    public static final String ORGANIZATION = "organization";
    public static final String BUILDING = "building";
    public static final String ROOM = "room";
    public static final List<String> VERTEX_LABELS = List.of(PERSON, ORGANIZATION, BUILDING, ROOM);

    // типы направленных рёбер
    public static final String MEMBER_OF = "member_of";
    public static final String PART_OF = "part_of";
    public static final String CAN_ACCESS = "can_access";
    public static final String CONTAINS = "contains";
    public static final String BOOKED = "booked";
    public static final List<String> EDGE_LABELS = List.of(MEMBER_OF, PART_OF, CAN_ACCESS, CONTAINS, BOOKED);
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

    public record VertexSpec(String uid, String label, Map<String, Object> props) {

        public boolean sameAs(Map<String, Object> actual) {
            return equalProps(props, actual);
        }
    }

    public record EdgeSpec(String eid, String label, String out, String in, Map<String, Object> props) {

        public boolean sameAs(String actualOut, String actualIn, Map<String, Object> actual) {
            return out.equals(actualOut) && in.equals(actualIn) && equalProps(props, actual);
        }
    }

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
