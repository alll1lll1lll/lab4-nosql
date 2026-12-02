package com.university.booking.graph;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.util.ser.GraphBinaryMessageSerializerV1;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import static org.junit.jupiter.api.Assertions.assertEquals;

@EnabledIfEnvironmentVariable(named = "GRAPH_INTEGRATION_HOST", matches = ".+")
class GraphSchemaIntegrationTest {

    @Test
    void freshCassandraSchemaRejectsDuplicateUidFromOverlappingTransactions() throws Exception {
        Cluster cluster = Cluster.build(System.getenv("GRAPH_INTEGRATION_HOST"))
                .port(8182).serializer(new GraphBinaryMessageSerializerV1()).create();
        try {
            var client = cluster.connect();
            String keyspace = "lab4_uid_test_" + UUID.randomUUID().toString().replace("-", "");
            String script = """
                    def graph = JanusGraphFactory.build()
                        .set('storage.backend', 'cql')
                        .set('storage.hostname', '127.0.0.1')
                        .set('storage.port', 9042)
                        .set('storage.cql.keyspace', '%s')
                        .set('storage.cql.local-datacenter', 'dc1')
                        .set('storage.cql.replication-strategy-class', 'NetworkTopologyStrategy')
                        .set('storage.cql.replication-strategy-options', ['dc1', '3'] as String[])
                        .set('storage.cql.read-consistency-level', 'LOCAL_QUORUM')
                        .set('storage.cql.write-consistency-level', 'LOCAL_QUORUM')
                        .set('storage.cql.init-wait-time', 2000)
                        .set('schema.default', 'none')
                        .set('index.search.backend', 'elasticsearch')
                        .set('index.search.hostname', '127.0.0.1')
                        .set('index.search.index-name', '%s').open()
                    def g = graph.traversal()
                    try {
                    """.formatted(keyspace, keyspace);
            script += "def create = { ->\n" + GraphSchema.CREATE + "\n}\n";
            script += """
                      assert create() == 'created'
                      assert create() == 'exists'
                      def state = graph.openManagement()
                      assert state.getConsistency(state.getGraphIndex('byUid')) == org.janusgraph.core.schema.ConsistencyModifier.LOCK
                      state.rollback()
                      def first = graph.newTransaction()
                      def second = graph.newTransaction()
                      try {
                        // Обе транзакции читают отсутствие uid до коммита первой.
                        assert !first.traversal().V().has('uid', 'person:race').hasNext()
                        assert !second.traversal().V().has('uid', 'person:race').hasNext()
                        first.addVertex(T.label, 'person', 'uid', 'person:race')
                        second.addVertex(T.label, 'person', 'uid', 'person:race')
                        first.commit()
                        def rejected = false
                        try {
                          second.commit()
                        } catch (Exception failure) {
                          def causes = []
                          for (def cause = failure; cause != null; cause = cause.cause) { causes << cause.class.simpleName }
                          assert causes.any { it in ['SchemaViolationException', 'PermanentLockingException'] } : causes
                          rejected = true
                        }
                        assert rejected : 'Второй коммит должен нарушать уникальность uid'
                        graph.tx().rollback()
                        assert g.V().has('uid', 'person:race').count().next() == 1
                        return 'verified'
                      } finally {
                        if (first.isOpen()) { first.rollback() }
                        if (second.isOpen()) { second.rollback() }
                      }
                    } finally {
                      g.close()
                      JanusGraphFactory.drop(graph)
                    }
                    """;
            var results = client.submit(script).all().get(6, TimeUnit.MINUTES);
            assertEquals("verified", results.getFirst().getString());
            client.close();
        } finally {
            cluster.close();
        }
    }

    @Test
    void migratesExistingDataAndResumesAnAlreadyCreatedIndex() throws Exception {
        Cluster cluster = Cluster.build(System.getenv("GRAPH_INTEGRATION_HOST"))
                .port(8182).serializer(new GraphBinaryMessageSerializerV1()).create();
        try {
            var client = cluster.connect();
            for (boolean interrupted : new boolean[]{false, true}) {
                String indexName = "lab4_schema_test_" + UUID.randomUUID().toString().replace("-", "");
                String script = """
                        def graph = JanusGraphFactory.build()
                            .set('storage.backend', 'inmemory')
                            .set('schema.default', 'none')
                            .set('index.search.backend', 'elasticsearch')
                            .set('index.search.hostname', '127.0.0.1')
                            .set('index.search.index-name', '%s').open()
                        def g = graph.traversal()
                        try {
                          def legacy = graph.openManagement()
                          legacy.makeVertexLabel('person').make()
                          legacy.makeVertexLabel('room').make()
                          def uid = legacy.makePropertyKey('uid').dataType(String.class).make()
                          legacy.buildIndex('byUid', Vertex.class).addKey(uid).unique().buildCompositeIndex()
                          legacy.makePropertyKey('name').dataType(String.class).make()
                          legacy.makePropertyKey('roomType').dataType(String.class).make()
                          legacy.makePropertyKey('capacity').dataType(Integer.class).make()
                          legacy.commit()
                          graph.addVertex(T.label, 'room', 'name', 'Migration test', 'roomType', 'LECTURE', 'capacity', 150)
                          graph.tx().commit()
                        """.formatted(indexName);
                if (interrupted) {
                    script += """
                              def pending = graph.openManagement()
                              pending.buildIndex('byText', Vertex.class)
                                  .addKey(pending.getPropertyKey('name'), Mapping.TEXT.asParameter())
                                  .addKey(pending.getPropertyKey('roomType'), Mapping.STRING.asParameter())
                                  .addKey(pending.getPropertyKey('capacity')).buildMixedIndex('search')
                              pending.commit()
                            """;
                }
                // Оборачиваем код в замыкание: return из CREATE не прерывает проверку результата.
                script += "def migrate = { ->\n" + GraphSchema.CREATE + "\n}\n";
                script += """
                          migrate()
                          migrate()
                          def state = graph.openManagement()
                          def index = state.getGraphIndex('byText')
                          assert index.getFieldKeys().every { index.getIndexStatus(it) == SchemaStatus.ENABLED }
                          assert state.getConsistency(state.getGraphIndex('byUid')) == org.janusgraph.core.schema.ConsistencyModifier.LOCK
                          state.rollback()
                          // Refresh нужен лишь для детерминированности теста: Elasticsearch near-real-time.
                          def refresh = new URL('http://127.0.0.1:9200/%s/_refresh').openConnection()
                          refresh.setRequestMethod('POST')
                          assert refresh.getResponseCode() == 200
                          assert g.V().has('name', org.janusgraph.core.attribute.Text.textContains('migration')).count().next() == 1
                          assert g.V().has('capacity', gte(100)).count().next() == 1
                          assert g.V().has('roomType', 'LECTURE').count().next() == 1
                          return 'verified'
                        } finally {
                          g.close()
                          JanusGraphFactory.drop(graph)
                        }
                        """.formatted(indexName);
                var results = client.submit(script).all().get(6, TimeUnit.MINUTES);
                assertEquals("verified", results.getFirst().getString());
            }
            client.close();
        } finally {
            cluster.close();
        }
    }
}
