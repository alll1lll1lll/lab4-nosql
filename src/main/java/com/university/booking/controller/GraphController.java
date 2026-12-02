package com.university.booking.controller;

import com.university.booking.exception.AccessDeniedException;
import com.university.booking.graph.experiment.GraphExperimentService;
import com.university.booking.graph.query.GraphAnalyticsService;
import com.university.booking.graph.query.GraphQueryService;
import com.university.booking.graph.sync.GraphSyncService;
import com.university.booking.graph.sync.ReconcileReport;
import com.university.booking.service.security.AccessService;
import com.university.booking.web.AdminOnly;
import com.university.booking.web.PersonAuthInterceptor;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import lombok.AllArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Графовая проекция (JanusGraph): обходы, наследование прав, связные компоненты, profile(),
 * синхронизация с MongoDB и эксперимент с глубоким обходом.
 */
@RestController
@RequestMapping("/api/graph")
@AllArgsConstructor
public class GraphController {

    private final GraphQueryService queries;
    private final GraphAnalyticsService analytics;
    private final GraphSyncService sync;
    private final GraphExperimentService experiment;
    private final AccessService accessService;

    // ---------------------------------------------------------------- обходы

    @GetMapping("/neighbors/{uid}")
    public ResponseEntity<GraphQueryService.NeighborsResponse> neighbors(
            @PathVariable("uid") String uid,
            @RequestParam(name = "depth", defaultValue = "2") int depth,
            @RequestParam(name = "direction", defaultValue = "both") String direction,
            @RequestParam(name = "edgeLabels", required = false) String edgeLabels,
            @RequestParam(name = "limit", defaultValue = "50") int limit) {
        List<String> labels = edgeLabels == null ? List.of()
                : Arrays.stream(edgeLabels.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
        return ResponseEntity.ok(queries.neighbors(uid, depth, direction, labels, Math.max(0, limit)));
    }

    /** Доступные помещения по наследованию прав. Свои — любому, чужие — только администратору. */
    @GetMapping("/access/{personId}")
    public ResponseEntity<GraphQueryService.AccessResponse> access(
            @PathVariable("personId") String personId,
            @RequestAttribute(PersonAuthInterceptor.PERSON_ID_ATTRIBUTE) String currentPersonId) {
        requireSelfOrAdmin(personId, currentPersonId);
        return ResponseEntity.ok(queries.access(personId, null));
    }

    @GetMapping("/access/{personId}/rooms/{roomId}")
    public ResponseEntity<GraphQueryService.AccessResponse> checkAccess(
            @PathVariable("personId") String personId,
            @PathVariable("roomId") String roomId,
            @RequestAttribute(PersonAuthInterceptor.PERSON_ID_ATTRIBUTE) String currentPersonId) {
        requireSelfOrAdmin(personId, currentPersonId);
        return ResponseEntity.ok(queries.access(personId, roomId));
    }

    // ---------------------------------------------------------------- алгоритмы и схема

    @AdminOnly
    @GetMapping("/components")
    public ResponseEntity<GraphAnalyticsService.ComponentsResponse> components(
            @RequestParam(name = "edges", defaultValue = "access") String edges,
            @RequestParam(name = "top", defaultValue = "10") int top) {
        return ResponseEntity.ok(analytics.components(edges, top));
    }

    @AdminOnly
    @GetMapping("/profile")
    public ResponseEntity<Map<String, Object>> profile(
            @RequestParam(name = "uid", defaultValue = "person:100000") String uid,
            @RequestParam(name = "name", required = false) String name,
            @RequestParam(name = "eid", required = false) String eid,
            @RequestParam(name = "role", defaultValue = "TEACHER") String role,
            @RequestParam(name = "fromDate", required = false) String fromDate) {
        return ResponseEntity.ok(analytics.compare(uid, name, eid, role, fromDate));
    }

    /** profile() одного обхода: uid, name, text, capacity, floor, role, eid, depth1, depth2, bookedByDate, deep. */
    @AdminOnly
    @GetMapping("/profile/{kind}")
    public ResponseEntity<Map<String, Object>> profileOne(
            @PathVariable("kind") String kind,
            @RequestParam(name = "arg") String arg,
            @RequestParam(name = "from", defaultValue = "") String from,
            @RequestParam(name = "depth", defaultValue = "1") int depth,
            @RequestParam(name = "startNo", defaultValue = "0") long startNo) {
        return ResponseEntity.ok(analytics.profile(kind, Map.of("arg", arg, "from", from, "depth", depth,
                "startNo", startNo)));
    }

    /** Поиск по mixed-индексу (слово целиком): /api/graph/search?text=аудитория&label=room&minCapacity=50 */
    @GetMapping("/search")
    public ResponseEntity<Map<String, Object>> search(
            @RequestParam(name = "text", required = false) String text,
            @RequestParam(name = "label", required = false) String label,
            @RequestParam(name = "roomType", required = false) String roomType,
            @RequestParam(name = "minCapacity", required = false) Integer minCapacity,
            @RequestParam(name = "limit", defaultValue = "50") int limit) {
        return ResponseEntity.ok(analytics.search(text, label, roomType, minCapacity, limit));
    }

    @AdminOnly
    @GetMapping("/schema")
    public ResponseEntity<Map<String, Object>> schema() {
        return ResponseEntity.ok(analytics.schema());
    }

    // ---------------------------------------------------------------- синхронизация

    @AdminOnly
    @PostMapping("/sync/reconcile")
    public ResponseEntity<ReconcileReport> reconcile(
            @RequestParam(name = "dryRun", defaultValue = "false") boolean dryRun,
            @RequestParam(name = "scan", defaultValue = "false") boolean scan) {
        return ResponseEntity.ok(sync.reconcileNow(dryRun, scan));
    }

    @AdminOnly
    @PostMapping("/sync/simulate-drift")
    public ResponseEntity<Map<String, Object>> simulateDrift(
            @RequestParam(name = "dropEdges", defaultValue = "20") int dropEdges) {
        return ResponseEntity.ok(sync.simulateDrift(dropEdges));
    }

    @AdminOnly
    @GetMapping("/sync/status")
    public ResponseEntity<Map<String, Object>> syncStatus() {
        return ResponseEntity.ok(sync.status());
    }

    // ---------------------------------------------------------------- эксперимент

    @AdminOnly
    @PostMapping("/experiment/generate")
    public ResponseEntity<Map<String, Object>> generate(
            @RequestParam(name = "nodes", defaultValue = "100000") int nodes,
            @RequestParam(name = "window", defaultValue = "50") int window,
            @RequestParam(name = "extra", defaultValue = "0.05") double extra,
            @RequestParam(name = "seed", defaultValue = "42") long seed,
            @RequestParam(name = "chunk", defaultValue = "10000") int chunk) {
        return ResponseEntity.ok(experiment.generate(nodes, window, extra, seed, chunk));
    }

    @AdminOnly
    @PostMapping("/experiment/deep")
    public ResponseEntity<Map<String, Object>> deep(
            @RequestParam(name = "run", required = false) String run,
            @RequestParam(name = "depths", defaultValue = "1,2,4,8,16,32,64") String depths,
            @RequestParam(name = "repeats", defaultValue = "5") int repeats,
            @RequestParam(name = "startNo", defaultValue = "0") long startNo) {
        return ResponseEntity.ok(experiment.deep(run, GraphExperimentService.parseDepths(depths), repeats, startNo));
    }

    @AdminOnly
    @GetMapping("/experiment/status")
    public ResponseEntity<Map<String, Object>> experimentStatus() {
        return ResponseEntity.ok(experiment.status());
    }

    @AdminOnly
    @DeleteMapping("/experiment")
    public ResponseEntity<Map<String, Object>> resetExperiment(
            @RequestParam(name = "scan", defaultValue = "false") boolean scan,
            @RequestParam(name = "run", required = false) String run,
            @RequestParam(name = "nodes", required = false) Long nodes) {
        return ResponseEntity.accepted().body(experiment.startReset(scan, run, nodes));
    }

    private void requireSelfOrAdmin(String personId, String currentPersonId) {
        if (!personId.equals(currentPersonId) && !accessService.isAdmin(currentPersonId)) {
            throw new AccessDeniedException("Права другого пользователя может смотреть только администратор");
        }
    }
}
