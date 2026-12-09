package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.runtime.connector.sink.SinkRuntimeProviderContext;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.ytsaurus.client.TestcontainersProxySelector;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.CreateNode;
import tech.ytsaurus.client.request.MountTable;
import tech.ytsaurus.client.request.PullQueue;
import tech.ytsaurus.client.request.RemoveNode;
import tech.ytsaurus.client.request.RowBatchReadOptions;
import tech.ytsaurus.client.request.UnmountTable;
import tech.ytsaurus.client.rows.QueueRowset;
import tech.ytsaurus.core.cypress.CypressNodeType;
import tech.ytsaurus.core.cypress.YPath;
import tech.ytsaurus.core.tables.ColumnValueType;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeMapNode;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.FlinkE2EYTBaseTest;
import tech.ytsaurus.flyt.connectors.ytsaurus.producer.queue.YtQueueWriteMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.utils.YtUtils;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs Flink jobs in the test JVM. */
@Timeout(120)
class YtQueueSinkE2ETest extends FlinkE2EYTBaseTest {
    private static final int ROW_COUNT = 7;
    private static final RowType ROW_TYPE = (RowType) DataTypes.ROW(
            DataTypes.FIELD("id", DataTypes.BIGINT()),
            DataTypes.FIELD("name", DataTypes.STRING())).getLogicalType();
    private static final TableSchema ROW_SCHEMA = TableSchema.builder()
            .addValue("id", ColumnValueType.INT64)
            .addValue("name", ColumnValueType.STRING)
            .build();
    private static final TableSchema COLUMN_SCHEMA = TableSchema.builder()
            .addValue("payload", ColumnValueType.STRING)
            .build();

    private String queuePath;
    private YTsaurusClient client;
    private boolean queueCreated;
    private boolean queueMounted;

    @BeforeAll
    static void useRpcProxyPublishedOnHost() {
        System.setProperty(YtUtils.RPC_PROXY_SELECTOR_CLASS_PROPERTY, TestcontainersProxySelector.class.getName());
    }

    @AfterAll
    static void resetRpcProxySelector() {
        System.clearProperty(YtUtils.RPC_PROXY_SELECTOR_CLASS_PROPERTY);
    }

    @BeforeEach
    void createClient() {
        queuePath = "//tmp/flyt_queue_sink_v2_" + UUID.randomUUID().toString().replace("-", "");
        client = makeClient();
    }

    @AfterEach
    void removeQueue() throws Exception {
        if (client != null) {
            try {
                if (queueMounted) {
                    client.unmountTableAndWaitTablets(UnmountTable.builder().setPath(queuePath).build())
                            .get(30, TimeUnit.SECONDS);
                }
                if (queueCreated) {
                    client.removeNode(RemoveNode.builder().setPath(YPath.simple(queuePath)).setForce(true).build())
                            .get(30, TimeUnit.SECONDS);
                }
            } finally {
                client.close();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(YtQueueWriteMode.class)
    void boundedFlinkJobCommitsFullBatchesAndFinalPartialBatch(YtQueueWriteMode mode) throws Exception {
        createQueue(mode, 1);
        writeRows(createSink(mode, true, null), 1);

        List<YTreeMapNode> rows = readRows(0);
        assertThat(rows).hasSize(ROW_COUNT);
        ObjectMapper mapper = new ObjectMapper();
        List<Long> ids = new ArrayList<>();
        for (YTreeMapNode written : rows) {
            if (mode == YtQueueWriteMode.ROW) {
                long id = written.getLong("id");
                ids.add(id);
                assertThat(written.getString("name")).isEqualTo(name(id));
            } else {
                JsonNode payload = mapper.readTree(written.getString("payload"));
                long id = payload.get("id").longValue();
                ids.add(id);
                assertThat(payload.get("name").textValue()).isEqualTo(name(id));
            }
        }
        assertThat(ids).containsExactlyElementsOf(
                LongStream.rangeClosed(1, ROW_COUNT).boxed().collect(Collectors.toList()));
    }

    @Test
    void routesRowsByKeyHash() throws Exception {
        createQueue(YtQueueWriteMode.ROW, 4);
        writeRows(createSink(YtQueueWriteMode.ROW, true, TableDistribution.ofHash(List.of("id"), null)), 2);

        Map<Integer, List<Long>> idsByTablet = new HashMap<>();
        for (int tablet = 0; tablet < 4; tablet++) {
            idsByTablet.put(tablet, readRows(tablet).stream().map(row -> row.getLong("id")).sorted()
                    .collect(Collectors.toList()));
        }
        assertThat(idsByTablet).isEqualTo(Map.of(
                0, List.of(2L), 1, List.of(4L), 2, List.of(5L, 6L), 3, List.of(1L, 3L, 7L)));
    }

    @Test
    void checkpointPublishesPartialBatch() throws Exception {
        createQueue(YtQueueWriteMode.ROW, 1);
        try (OneInputStreamOperatorTestHarness<RowData, CommittableMessage<Void>> harness = createHarness()) {
            harness.open();
            harness.processElement(row(1), 0L);
            assertThat(readRows(0)).isEmpty();

            harness.prepareSnapshotPreBarrier(1L);
            harness.snapshot(1L, 0L);

            List<YTreeMapNode> rows = readRows(0);
            assertThat(rows).hasSize(1);
            assertThat(rows.get(0).getLong("id")).isEqualTo(1);
            assertThat(rows.get(0).getString("name")).isEqualTo(name(1));
        }
        assertThat(readRows(0)).hasSize(1);
    }

    @Test
    void closeWithoutCheckpointDoesNotPublishPendingTransactionOrBuffer() throws Exception {
        createQueue(YtQueueWriteMode.ROW, 1);
        try (OneInputStreamOperatorTestHarness<RowData, CommittableMessage<Void>> harness = createHarness()) {
            harness.open();
            // The third row sends the first two rows to an uncommitted transaction and remains buffered.
            harness.processElement(row(1), 0L);
            harness.processElement(row(2), 0L);
            harness.processElement(row(3), 0L);
            assertThat(readRows(0)).isEmpty();
        }
        assertThat(readRows(0)).isEmpty();
    }

    private void createQueue(YtQueueWriteMode mode, int tabletCount) throws Exception {
        TableSchema schema = mode == YtQueueWriteMode.ROW ? ROW_SCHEMA : COLUMN_SCHEMA;
        client.createNode(CreateNode.builder()
                .setPath(YPath.simple(queuePath))
                .setType(CypressNodeType.TABLE)
                .setAttributes(Map.of("dynamic", YTree.booleanNode(true), "schema", schema.toYTree(),
                        "tablet_count", YTree.integerNode(tabletCount)))
                .build()).get(30, TimeUnit.SECONDS);
        queueCreated = true;
        client.mountTableAndWaitTablets(MountTable.builder().setPath(queuePath).build())
                .get(30, TimeUnit.SECONDS);
        queueMounted = true;
    }

    private static void writeRows(Sink<RowData> sink, int parallelism) throws Exception {
        Configuration configuration = new Configuration();
        configuration.setString("rest.bind-port", "0");
        configuration.setString("restart-strategy.type", "none");
        StreamExecutionEnvironment environment =
                StreamExecutionEnvironment.createLocalEnvironment(parallelism, configuration);
        List<RowData> input = LongStream.rangeClosed(1, ROW_COUNT).mapToObj(YtQueueSinkE2ETest::row)
                .collect(Collectors.toList());
        environment.fromCollection(input, InternalTypeInfo.of(ROW_TYPE)).sinkTo(sink);
        environment.execute("YT queue Sink V2 integration");
    }

    private Sink<RowData> createSink(YtQueueWriteMode mode, boolean bounded, TableDistribution distribution) {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "ytsaurus-queue");
        options.put("proxy", YT.getProxyURLForHost());
        options.put("path", queuePath);
        options.put("credentials-source", "options");
        options.put("username", "root");
        options.put("token", "local-test");
        options.put("format", mode == YtQueueWriteMode.ROW ? "yson" : "json");
        options.put("sink.write-mode", mode.name());
        if (mode == YtQueueWriteMode.COLUMN) {
            options.put("sink.value-column", "payload");
        }
        options.put("rows-in-modification-limit", "2");
        options.put("rows-in-transaction-limit", "5");
        options.put("flush-modification-period", "0 ms");
        options.put("commit-transaction-period", "0 ms");
        options.put("retry-strategy", "NO_RETRY");
        ResolvedCatalogTable table = new ResolvedCatalogTable(
                CatalogTable.newBuilder()
                        .schema(Schema.newBuilder().column("id", DataTypes.BIGINT())
                                .column("name", DataTypes.STRING()).build())
                        .options(options).distribution(distribution).build(),
                ResolvedSchema.of(Column.physical("id", DataTypes.BIGINT()),
                        Column.physical("name", DataTypes.STRING())));
        DynamicTableSink sink = FactoryUtil.createTableSink(null,
                ObjectIdentifier.of("catalog", "database", "queue"), table,
                new Configuration(), getClass().getClassLoader(), false);
        return ((SinkV2Provider) sink.getSinkRuntimeProvider(new SinkRuntimeProviderContext(bounded))).createSink();
    }

    private OneInputStreamOperatorTestHarness<RowData, CommittableMessage<Void>> createHarness() throws Exception {
        OneInputStreamOperatorTestHarness<RowData, CommittableMessage<Void>> harness =
                new OneInputStreamOperatorTestHarness<>(
                        new SinkWriterOperatorFactory<RowData, Void>(createSink(YtQueueWriteMode.ROW, false, null)),
                        new RowDataSerializer(ROW_TYPE));
        harness.getStreamConfig().setCheckpointingEnabled(true);
        return harness;
    }

    private List<YTreeMapNode> readRows(int tablet) throws Exception {
        List<YTreeMapNode> rows = new ArrayList<>();
        long offset = 0;
        while (true) {
            QueueRowset batch = client.pullQueue(PullQueue.builder()
                    .setQueuePath(YPath.simple(queuePath)).setPartitionIndex(tablet).setOffset(offset)
                    .setRowBatchReadOptions(RowBatchReadOptions.builder().setMaxRowCount(ROW_COUNT + 1).build())
                    .build()).get(30, TimeUnit.SECONDS);
            if (batch.getRows().isEmpty()) {
                return rows;
            }
            assertThat(batch.getStartOffset()).isEqualTo(offset);
            batch.getRows().forEach(row -> rows.add(row.toYTreeMap(batch.getSchema(), false)));
            assertThat(rows).hasSizeLessThanOrEqualTo(ROW_COUNT);
            offset = batch.getFinishOffset();
        }
    }

    private static RowData row(long id) {
        return GenericRowData.of(id, StringData.fromString(name(id)));
    }

    private static String name(long id) {
        return "row-" + id + "-тест";
    }
}
