package com.university.booking.graph.sync;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record ReconcileReport(String mode, boolean dryRun, Instant startedAt, long readMs, long applyMs,
                              Map<String, Integer> expected, Map<String, Integer> actual,
                              Map<String, Integer> diff, Map<String, Map<String, Integer>> byLabel,
                              Map<String, Integer> applied, List<String> samples,
                              int danglingCount, List<String> dangling, boolean consistent) {
}
