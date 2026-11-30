package com.university.booking.model;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Корпус. Отдельной коллекции нет: корпус выводится из помещения. Идентификатор — префикс id
 * помещения до дефиса (K49-1216 -> K49), название — location без этажа.
 */
public record Building(String id, String name) {

    private static final Pattern FLOOR = Pattern.compile(",\\s*этаж\\s*(-?\\d+)\\s*$");

    public static Building of(Room room) {
        String id = room.getId().contains("-") ? room.getId().substring(0, room.getId().indexOf('-')) : room.getId();
        String location = room.getLocation() == null ? id : room.getLocation();
        Matcher m = FLOOR.matcher(location);
        return new Building(id, m.find() ? location.substring(0, m.start()).trim() : location.trim());
    }

    public static Optional<Integer> floorOf(Room room) {
        if (room.getLocation() == null) {
            return Optional.empty();
        }
        Matcher m = FLOOR.matcher(room.getLocation());
        return m.find() ? Optional.of(Integer.parseInt(m.group(1))) : Optional.empty();
    }
}
