package com.university.booking.events;

import java.util.Map;

/**
 * Изменение в исходном хранилище (MongoDB), опубликованное после коммита. Используется
 * синхронизацией графовой проекции: по типу события и entityId вычисляются затронутые вершины.
 */
public record DomainChangeEvent(EventType type, String entityId, Map<String, Object> payload) {
}
