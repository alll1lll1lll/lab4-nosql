package com.university.booking.graph;

/**
 * Схема графа (выполняется на JanusGraph Server через ManagementSystem). Схема явная:
 * на сервере schema.default = none, поэтому неизвестный label или свойство — ошибка, а не
 * молчаливое создание типа.
 *
 * <p>Индексы:
 * <ul>
 *   <li>{@code byUid} — composite, unique: стабильный идентификатор вершины ("person:100000").
 *       Через него идут все точечные поиски и сверка с MongoDB.</li>
 *   <li>{@code byKind} — composite по типу вершины предметной области (kind = label): полная
 *       сверка читает вершины через индекс, а не сканом всего графа (в нём могут быть 100k+
 *       вершин эксперимента).</li>
 *   <li>{@code personsByRole} — composite по role, только для label person.</li>
 *   <li>{@code edgesByEid} — composite по стабильному идентификатору ребра.</li>
 *   <li>{@code expNodesByNo} — composite по номеру вершины эксперимента.</li>
 *   <li>{@code byText} — mixed (бэкенд search = Lucene): name как TEXT (полнотекстовый поиск
 *       textContains), roomType как STRING, capacity — числовые диапазоны. Хранится вне Cassandra
 *       и обновляется асинхронно; уникальность не поддерживает.</li>
 *   <li>{@code bookedByDate} — vertex-centric индекс рёбер booked по дате (история бронирований
 *       одной аудитории или человека читается в порядке даты без сортировки).</li>
 * </ul>
 * Ключи и индексы создаются в одной management-транзакции, поэтому индексы сразу ENABLED и
 * reindex не нужен.
 */
public final class GraphSchema {

    public static final String CREATE = """
            def ensureMixed = {
              graph.tx().rollback()
              def check = graph.openManagement()
              def idx = check.getGraphIndex('byText')
              def states = idx.getFieldKeys().collect { idx.getIndexStatus(it) }.unique()
              check.rollback()
              if (states == [SchemaStatus.ENABLED]) { return }
              if (states.any { !(it in [SchemaStatus.INSTALLED, SchemaStatus.REGISTERED, SchemaStatus.ENABLED]) }) {
                throw new IllegalStateException('byText: требуется ручное восстановление индекса: ' + states)
              }
              def registered = org.janusgraph.graphdb.database.management.ManagementSystem.awaitGraphIndexStatus(graph, 'byText')
                  .status(SchemaStatus.REGISTERED, SchemaStatus.ENABLED)
                  .timeout(5, java.time.temporal.ChronoUnit.MINUTES).call()
              if (!registered.getSucceeded()) { throw new IllegalStateException('byText: регистрация не завершена: ' + registered) }
              def reindex = graph.openManagement()
              try {
                def metrics = reindex.updateIndex(reindex.getGraphIndex('byText'), SchemaAction.REINDEX).get()
                if (metrics.get(org.janusgraph.diskstorage.keycolumnvalue.scan.ScanMetrics.Metric.FAILURE) != 0) {
                  throw new IllegalStateException('byText: ошибки переиндексации: ' + metrics)
                }
                reindex.commit()
              } finally {
                if (reindex.isOpen()) { reindex.rollback() }
              }
              def enabled = org.janusgraph.graphdb.database.management.ManagementSystem.awaitGraphIndexStatus(graph, 'byText')
                  .status(SchemaStatus.ENABLED).timeout(5, java.time.temporal.ChronoUnit.MINUTES).call()
              if (!enabled.getSucceeded()) { throw new IllegalStateException('byText: индекс не включён: ' + enabled) }
            }
            // Вычисляемые ключи OLAP (GraphComputer пишет их в свойства вершин в памяти). При
            // schema.default=none они тоже должны быть объявлены, иначе VertexProgram падает с
            // "Property Key with given name does not exist".
            def computeKeys = ['component', 'gremlin.traversalVertexProgram.haltedTraversers']
            mgmt = graph.openManagement()
            if (mgmt.getVertexLabel('person') != null) {
              def missing = computeKeys.findAll { !mgmt.containsPropertyKey(it) }
              missing.each { mgmt.makePropertyKey(it).dataType(Object.class).cardinality(Cardinality.SINGLE).make() }
              def uidIndex = mgmt.getGraphIndex('byUid')
              if (mgmt.getConsistency(uidIndex) != org.janusgraph.core.schema.ConsistencyModifier.LOCK) {
                mgmt.setConsistency(uidIndex, org.janusgraph.core.schema.ConsistencyModifier.LOCK)
                missing << 'byUid:LOCK'
              }
              // миграция: индекс byKind (ключ и индекс в одной транзакции — индекс сразу ENABLED)
              if (!mgmt.containsPropertyKey('kind')) {
                def kindKey = mgmt.makePropertyKey('kind').dataType(String.class).cardinality(Cardinality.SINGLE).make()
                mgmt.buildIndex('byKind', Vertex.class).addKey(kindKey).buildCompositeIndex()
                missing << 'kind'
              }
              // миграция: mixed-индекс byText поверх УЖЕ существующих ключей. Индекс по старым данным
              // проходит жизненный цикл INSTALLED -> REGISTERED -> (REINDEX) -> ENABLED.
              def newMixed = mgmt.getGraphIndex('byText') == null
              if (newMixed) {
                mgmt.buildIndex('byText', Vertex.class)
                    .addKey(mgmt.getPropertyKey('name'), Mapping.TEXT.asParameter())
                    .addKey(mgmt.getPropertyKey('roomType'), Mapping.STRING.asParameter())
                    .addKey(mgmt.getPropertyKey('capacity'))
                    .buildMixedIndex('search')
                missing << 'byText'
              }
              if (!missing) {
                mgmt.rollback()
                ensureMixed()
                return 'exists'
              }
              mgmt.commit()
              ensureMixed()
              return 'upgraded ' + missing
            }
            def str = { n -> mgmt.makePropertyKey(n).dataType(String.class).cardinality(Cardinality.SINGLE).make() }
            def intKey = { n -> mgmt.makePropertyKey(n).dataType(Integer.class).cardinality(Cardinality.SINGLE).make() }
            def lng = { n -> mgmt.makePropertyKey(n).dataType(Long.class).cardinality(Cardinality.SINGLE).make() }
            def bool = { n -> mgmt.makePropertyKey(n).dataType(Boolean.class).cardinality(Cardinality.SINGLE).make() }

            uid = str('uid'); eid = str('eid'); name = str('name'); role = str('role'); type = str('type')
            roomType = str('roomType'); level = str('level'); status = str('status'); since = str('since')
            eventDate = str('eventDate'); grantedBy = str('grantedBy'); organizationId = str('organizationId')
            parentType = str('parentType'); kind = str('kind')
            capacity = intKey('capacity'); floor = intKey('floor')
            teacherOnly = bool('teacherOnly'); active = bool('active')
            syncedAt = lng('syncedAt'); expNo = lng('expNo'); expRun = str('expRun')
            computeKeys.each { mgmt.makePropertyKey(it).dataType(Object.class).cardinality(Cardinality.SINGLE).make() }

            person = mgmt.makeVertexLabel('person').make()
            organization = mgmt.makeVertexLabel('organization').make()
            building = mgmt.makeVertexLabel('building').make()
            room = mgmt.makeVertexLabel('room').make()
            expNode = mgmt.makeVertexLabel('exp_node').make()

            memberOf = mgmt.makeEdgeLabel('member_of').multiplicity(Multiplicity.SIMPLE).make()
            partOf = mgmt.makeEdgeLabel('part_of').multiplicity(Multiplicity.MANY2ONE).make()
            canAccess = mgmt.makeEdgeLabel('can_access').multiplicity(Multiplicity.SIMPLE).make()
            contains = mgmt.makeEdgeLabel('contains').multiplicity(Multiplicity.ONE2MANY).make()
            booked = mgmt.makeEdgeLabel('booked').multiplicity(Multiplicity.MULTI).make()
            expLink = mgmt.makeEdgeLabel('exp_link').multiplicity(Multiplicity.MULTI).make()

            mgmt.addConnection(memberOf, person, organization)
            mgmt.addConnection(partOf, organization, organization)
            mgmt.addConnection(canAccess, organization, building)
            mgmt.addConnection(canAccess, organization, room)
            mgmt.addConnection(contains, building, room)
            mgmt.addConnection(booked, person, room)
            mgmt.addConnection(expLink, expNode, expNode)

            def newUidIndex = mgmt.buildIndex('byUid', Vertex.class).addKey(uid).unique().buildCompositeIndex()
            mgmt.setConsistency(newUidIndex, org.janusgraph.core.schema.ConsistencyModifier.LOCK)
            mgmt.buildIndex('byKind', Vertex.class).addKey(kind).buildCompositeIndex()
            mgmt.buildIndex('personsByRole', Vertex.class).addKey(role).indexOnly(person).buildCompositeIndex()
            mgmt.buildIndex('edgesByEid', Edge.class).addKey(eid).buildCompositeIndex()
            mgmt.buildIndex('expNodesByNo', Vertex.class).addKey(expRun).addKey(expNo).indexOnly(expNode).buildCompositeIndex()
            mgmt.buildEdgeIndex(booked, 'bookedByDate', Direction.BOTH, Order.desc, eventDate)
            mgmt.buildIndex('byText', Vertex.class)
                .addKey(name, Mapping.TEXT.asParameter())
                .addKey(roomType, Mapping.STRING.asParameter())
                .addKey(capacity)
                .buildMixedIndex('search')
            mgmt.commit()
            'created'
            """;

    public static final String DESCRIBE = """
            def storageInfo = {
              def c = graph.getConfiguration().getConfiguration()
              def opt = { n -> try { def v = c.get(org.janusgraph.diskstorage.cql.CQLConfigOptions."${n}"); v instanceof Object[] ? v.join(',') : String.valueOf(v) } catch (e) { 'n/a' } }
              [backend: String.valueOf(c.get(org.janusgraph.graphdb.configuration.GraphDatabaseConfiguration.STORAGE_BACKEND)),
               keyspace: opt('KEYSPACE'), readConsistency: opt('READ_CONSISTENCY'),
               writeConsistency: opt('WRITE_CONSISTENCY'), replication: opt('REPLICATION_OPTIONS')]
            }
            mgmt = graph.openManagement()
            try {
              def vertexIdx = mgmt.getGraphIndexes(Vertex.class).collect { i ->
                [name: i.name(), type: i.isCompositeIndex() ? 'composite' : 'mixed', unique: i.isUnique(),
                 consistency: i.isCompositeIndex() ? mgmt.getConsistency(i).toString() : null,
                 element: 'vertex', keys: i.getFieldKeys().collect { it.name() },
                 status: i.getFieldKeys().collect { i.getIndexStatus(it).toString() }.unique()] }
              def edgeIdx = mgmt.getGraphIndexes(Edge.class).collect { i ->
                [name: i.name(), type: i.isCompositeIndex() ? 'composite' : 'mixed', unique: i.isUnique(),
                 consistency: i.isCompositeIndex() ? mgmt.getConsistency(i).toString() : null,
                 element: 'edge', keys: i.getFieldKeys().collect { it.name() },
                 status: i.getFieldKeys().collect { i.getIndexStatus(it).toString() }.unique()] }
              def rel = mgmt.getRelationTypes(EdgeLabel.class).collectMany { l ->
                mgmt.getRelationIndexes(l).collect { r -> [name: r.name(), type: 'vertex-centric', edge: l.name(),
                   direction: r.getDirection().toString(), sortKey: r.getSortKey().collect { it.name() },
                   status: r.getIndexStatus().toString()] } }
              // в списке: Map верхнего уровня Gremlin Server развернул бы на отдельные записи
              [[indexes: vertexIdx + edgeIdx + rel,
               vertexLabels: mgmt.getVertexLabels().collect { it.name() },
               edgeLabels: mgmt.getRelationTypes(EdgeLabel.class).collect { [name: it.name(), multiplicity: it.multiplicity().toString()] },
               storage: storageInfo()]]
            } finally {
              mgmt.rollback()
            }
            """;

    private GraphSchema() {
    }
}
