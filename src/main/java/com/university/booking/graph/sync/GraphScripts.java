package com.university.booking.graph.sync;

/**
 * Groovy-скрипты чтения и пакетной записи проекции. Выполняются на JanusGraph Server одной
 * транзакцией на пакет; результат всегда — списки Map со строками и числами.
 */
final class GraphScripts {

    /**
     * Вершины: по списку uid (частичная сверка), через индекс byKind (полная) или сканом по
     * меткам (FULL_SCAN — находит и вершины, записанные в обход синхронизации без kind).
     */
    static final String READ_VERTICES = """
            (uids != null ? g.V().has('uid', within(uids))
              : scan ? g.V().hasLabel(within(labels)) : g.V().has('kind', within(labels)))
              .project('id', 'uid', 'label', 'props')
                .by(id()).by(coalesce(values('uid'), constant(''))).by(label()).by(valueMap().by(unfold()))
              .toList()
            """;

    /** Рёбра заданных типов (полная), инцидентные вершинам из uids (частичная) или по eid. */
    static final String READ_EDGES = """
            def t
            if (eids != null) { t = g.E().has('eid', within(eids)) }
            else if (uids != null) { t = g.V().has('uid', within(uids)).bothE().hasLabel(within(labels)).dedup() }
            else if (scan) { t = g.E().hasLabel(within(labels)) }
            else { t = g.V().has('kind', within(vertexLabels)).outE().hasLabel(within(labels)) }
            t.project('id', 'eid', 'label', 'out', 'in', 'props')
                .by(id().map { it.get().toString() })
                .by(coalesce(values('eid'), constant('')))
                .by(label())
                .by(coalesce(outV().values('uid'), constant('')))
                .by(coalesce(inV().values('uid'), constant('')))
                .by(valueMap())
              .toList()
            """;

    /** Какие из uid уже есть в графе. */
    static final String EXISTING_UIDS = "g.V().has('uid', within(uids)).values('uid').toList()";

    static final String UPSERT_VERTICES = """
            def n = 0
            rows.each { r ->
              def found = g.V().has('uid', r.uid).tryNext()
              def v = found.isPresent() ? found.get() : graph.addVertex(T.label, r.label, 'uid', r.uid)
              r.props.each { k, val -> if (val == null) { v.property(k).remove() } else { v.property(k, val) } }
              r.remove.each { k -> v.property(k).remove() }
              v.property('kind', r.label)
              v.property('syncedAt', now)
              n++
            }
            graph.tx().commit()
            n
            """;

    static final String DROP_VERTICES = """
            def n = 0
            def found = []
            if (uids) { found += g.V().has('uid', within(uids)).toList() }
            if (ids) { found += g.V(ids.toArray()).toList() }
            found.each { it.remove() }
            n = found.size()
            graph.tx().commit()
            n
            """;

    static final String UPSERT_EDGES = """
            def n = 0
            def ends = [:]
            def uids = (rows.collect { it.out } + rows.collect { it.in }).unique()
            g.V().has('uid', within(uids)).toList().each { ends[it.value('uid')] = it }
            // идемпотентность: прежние копии рёбер с теми же eid удаляются одним запросом
            g.E().has('eid', within(rows.collect { it.eid })).drop().iterate()
            rows.each { r ->
              def o = ends[r.out]
              def i = ends[r.in]
              if (o == null || i == null) { throw new IllegalStateException('нет вершины для ребра ' + r.eid) }
              def e = o.addEdge(r.label, i, 'eid', r.eid)
              r.props.each { k, val -> if (val != null) { e.property(k, val) } }
              e.property('syncedAt', now)
              n++
            }
            graph.tx().commit()
            n
            """;

    static final String DROP_EDGES = """
            def n = 0
            def found = []
            if (eids) { found += g.E().has('eid', within(eids)).toList() }
            if (ids) { found += g.E(ids.toArray()).toList() }
            found.unique { it.id().toString() }.each { it.remove() }
            n = found.size()
            graph.tx().commit()
            n
            """;

    /**
     * Демонстрация расхождений (только для защиты/эксперимента): портит граф в обход синхронизации —
     * удаляет рёбра, дублирует, меняет свойство, добавляет лишнюю вершину и ребро без eid.
     */
    static final String SIMULATE_DRIFT = """
            def rnd = new Random()
            def booked = g.E().hasLabel('booked').limit(5000).toList()
            Collections.shuffle(booked, rnd)
            def dropped = booked.take(dropEdges)
            def dups = booked.drop(dropEdges).take(3)
            dups.each { e -> e.outVertex().addEdge('booked', e.inVertex(), 'eid', e.value('eid'), 'status', 'DRAFT') }
            dropped.each { it.remove() }
            def room = g.V().hasLabel('room').limit(1).next()
            room.property('capacity', 9999)
            def ghostUid = 'person:ghost-' + System.currentTimeMillis()
            graph.addVertex(T.label, 'person', 'uid', ghostUid, 'kind', 'person', 'name', 'Призрак')
            g.V().hasLabel('person').limit(1).next().addEdge('booked', room)
            graph.tx().commit()
            [[droppedEdges: dropped.size(), duplicatedEdges: dups.size(), changedVertex: room.value('uid'),
              extraVertex: ghostUid, orphanEdges: 1]]
            """;

    private GraphScripts() {
    }
}
