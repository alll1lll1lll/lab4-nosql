package com.university.booking.service.room;

import com.university.booking.model.Building;
import com.university.booking.model.Room;
import com.university.booking.repository.RoomRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/** Корпуса, выведенные из помещений (своей коллекции у корпусов нет). */
@Service
@RequiredArgsConstructor
public class BuildingCatalog {

    private final RoomRepository roomRepository;

    public List<Building> all() {
        Map<String, Building> byId = new TreeMap<>();
        for (Room room : roomRepository.findAll()) {
            Building b = Building.of(room);
            byId.putIfAbsent(b.id(), b);
        }
        return List.copyOf(byId.values());
    }

    public Optional<Building> find(String id) {
        return all().stream().filter(b -> b.id().equals(id)).findFirst();
    }
}
