package com.university.booking.graph.sync;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Результат сверки графовой проекции с MongoDB.
 *
 * @param mode       FULL — весь граф, SCOPE — вершины из scope и их рёбра, BOOKINGS — рёбра заявок
 * @param dryRun     только посчитать расхождения, ничего не исправлять
 * @param expected   сколько вершин/рёбер ожидается по MongoDB (в пределах scope)
 * @param actual     сколько их было в графе до исправления
 * @param diff       расхождения по категориям (missingVertices, changedEdges, ...)
 * @param byLabel    те же расхождения по типам вершин/рёбер
 * @param applied    сколько элементов записано/удалено (0 при dryRun)
 * @param samples    примеры расхождений (до 20)
 * @param dangling   ссылки в MongoDB на несуществующие объекты (в граф не попадают)
 * @param consistent расхождений не было
 */
public record ReconcileReport(String mode, boolean dryRun, Instant startedAt, long readMs, long applyMs,
                              Map<String, Integer> expected, Map<String, Integer> actual,
                              Map<String, Integer> diff, Map<String, Map<String, Integer>> byLabel,
                              Map<String, Integer> applied, List<String> samples,
                              int danglingCount, List<String> dangling, boolean consistent) {
}
