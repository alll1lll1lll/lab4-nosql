package com.university.booking.events;

import java.util.Map;

public record DomainChangeEvent(EventType type, String entityId, Map<String, Object> payload) {
}
