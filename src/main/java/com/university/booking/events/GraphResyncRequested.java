package com.university.booking.events;

/** Массовое изменение данных в обход сервисов (генерация демо-данных): нужна полная сверка графа. */
public record GraphResyncRequested(String reason) {
}
