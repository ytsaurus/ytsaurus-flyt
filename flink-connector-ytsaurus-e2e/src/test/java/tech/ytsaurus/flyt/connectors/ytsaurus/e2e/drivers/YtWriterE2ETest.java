package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import lombok.SneakyThrows;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.factories.FactoryUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.ytsaurus.client.TestcontainersProxySelector;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.GetNode;
import tech.ytsaurus.client.request.SelectRowsRequest;
import tech.ytsaurus.core.cypress.YPath;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeListNode;
import tech.ytsaurus.ysontree.YTreeMapNode;
import tech.ytsaurus.ysontree.YTreeNode;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.ReshardStrategy;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.FlinkE2EYTBaseTest;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.YTContainers;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.writer.WriterTestData;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.writer.YtWriterE2EJob;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.writer.YtWriterE2EJobArgs;

import static org.assertj.core.api.Assertions.assertThat;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.RESHARD_LAST_PARTITIONS_COUNT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.RESHARD_STRATEGY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.RESHARD_TABLET_COUNT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.RESHARD_UNIFORM;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.constants.YtConsts.YT_TABLET_COUNT_ATTRIBUTE_NAME;

public class YtWriterE2ETest extends FlinkE2EYTBaseTest {
    private static final Path PLAIN_PREFIX = Path.of("data/writer/plain/");
    private static final Path PARTITIONED_PREFIX = Path.of("data/writer/partitioned/");
    private static final String TABLES_ROOT_DIR = "//home/flyt-e2e";

    @SneakyThrows
    @ParameterizedTest
    @ValueSource(strings = "small")
    public void testWritePlain(String source) {
        WriterTestData testData = WriterTestData.fromTestResources(PLAIN_PREFIX, source);

        YPath targetFolder = YPath.simple(TABLES_ROOT_DIR + "/" + testData.getPrefix() + "/" + UUID.randomUUID());
        executeWriteJobInDocker(testData, targetFolder);
        YPath targetTable = targetFolder.child(targetFolder.name());

        openYPathInUI(targetTable);
        try (YTsaurusClient client = makeClient()) {
            assertThat(client.existsNode(targetFolder.toStableString()).get()).isTrue();
            assertThat(client.existsNode(targetTable.toStableString()).get()).isTrue();

            List<YTreeNode> actual = client
                    .selectRows(SelectRowsRequest.builder()
                            .setQuery(String.format("SELECT * FROM [%s]", targetTable.toStableString()))
                            .build())
                    .get()
                    .getYTreeRows().stream()
                    .map(it -> (YTreeNode) it)
                    .collect(Collectors.toList());
            assertThat(actual).containsExactlyInAnyOrderElementsOf(testData.getExpectedData().asList());

            GetNode getNodeRequest = GetNode.builder()
                    .setPath(targetTable)
                    .setAttributes(List.of("compression_codec"))
                    .build();
            assertThat(client.getNode(getNodeRequest).get()
                    .getAttribute("compression_codec").orElseThrow().stringValue()).isEqualTo("zstd_5");
        }
    }

    @SneakyThrows
    @ParameterizedTest
    @ValueSource(strings = {"data1", "data2", "data3"})
    public void testWritePartitioned(String source) {
        WriterTestData testData = WriterTestData.fromTestResources(PARTITIONED_PREFIX, source);

        YPath targetFolder = YPath.simple(TABLES_ROOT_DIR + "/" + testData.getPrefix() + "/" + UUID.randomUUID());
        executeWriteJobLocally(testData, targetFolder);

        openYPathInUI(targetFolder);
        try (YTsaurusClient client = makeClient()) {
            assertThat(client.existsNode(targetFolder.toStableString()).get()).isTrue();
            YTreeNode listNode = client.listNode(targetFolder).get();
            assertThat(listNode.isListNode()).isTrue();
            assertThat(fetchAndFillPerPartitionRowMap(client, targetFolder, listNode.listNode()))
                    .isEqualTo(testData.getExpectedData());
        }
    }

    @Test
    public void testResharding() throws Exception {
        YPath targetFolder = YPath.simple(TABLES_ROOT_DIR + "/partitioned/" + UUID.randomUUID());

        Configuration tableConf = new Configuration();
        tableConf.set(RESHARD_STRATEGY, ReshardStrategy.FIXED);
        tableConf.set(RESHARD_TABLET_COUNT, 5);
        tableConf.set(RESHARD_UNIFORM, true);

        WriterTestData testData1 = WriterTestData.fromTestResources(PARTITIONED_PREFIX, "data1");
        executeWriteJobLocally(testData1, targetFolder, tableConf);

        WriterTestData testData2 = WriterTestData.fromTestResources(PARTITIONED_PREFIX, "data2");
        tableConf.set(RESHARD_TABLET_COUNT, 9);
        executeWriteJobLocally(testData2, targetFolder, tableConf);

        WriterTestData testData3 = WriterTestData.fromTestResources(PARTITIONED_PREFIX, "data3");
        tableConf.set(RESHARD_STRATEGY, ReshardStrategy.LAST_PARTITIONS);
        tableConf.set(RESHARD_LAST_PARTITIONS_COUNT, 4);
        executeWriteJobLocally(testData3, targetFolder, tableConf);

        openYPathInUI(targetFolder);

        try (YTsaurusClient client = makeClient()) {
            GetNode getNodeRequest = GetNode.builder()
                    .setPath(targetFolder)
                    .setAttributes(List.of(YT_TABLET_COUNT_ATTRIBUTE_NAME))
                    .build();
            Map<String, Integer> partitionsTabletCount =
                    client.getNode(getNodeRequest).get().asMap().entrySet().stream()
                            .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue()
                                    .getAttribute(YT_TABLET_COUNT_ATTRIBUTE_NAME).orElseThrow().intValue()));
            assertThat(partitionsTabletCount).isEqualTo(Map.of(
                    "2024-11-28", 5, "2024-11-30", 5,
                    "2024-11-29", 9, "2024-12-01", 9,
                    "2024-12-02", 9, "2024-12-03", 8));
        }
    }

    private void executeWriteJobInDocker(WriterTestData testData, YPath targetFolder) {
        submitJobAndAwait(YtWriterE2EJob.class, buildJobArgs(testData, targetFolder));
    }

    private void executeWriteJobLocally(WriterTestData testData, YPath targetFolder) {
        executeWriteJobLocally(testData, targetFolder, new Configuration());
    }

    private void executeWriteJobLocally(WriterTestData testData, YPath targetFolder, Configuration tableConfig) {
        tableConfig.set(FactoryUtil.SINK_PARALLELISM, 1); // TODO fix tests with parallelism > 1
        YtWriterE2EJobArgs args = buildJobArgs(testData, targetFolder).toBuilder()
                .cluster(YT.getProxyURLForHost())
                .tableConfig(tableConfig)
                .rpcProxySelectorClass(TestcontainersProxySelector.class)
                .build();
        YtWriterE2EJob.localExecution().runJob(args);
    }

    private YtWriterE2EJobArgs buildJobArgs(WriterTestData testData, YPath targetFolder) {
        return YtWriterE2EJobArgs.builder()
                .cluster(YT.getProxyURLForDocker())
                .user(YTContainers.DEFAULT_USER)
                .targetFolder(targetFolder.toStableString())
                .source(testData.getSource())
                .sourceSchema(testData.getSourceSchema())
                .targetSchema(testData.getTargetSchema())
                .ysonSchema(testData.getYsonSchema())
                .partitionKey(testData.getAdditionalParams().getPartitionKey())
                .partitionScale(testData.getAdditionalParams().getPartitionScale())
                .build();
    }

    @SneakyThrows
    private YTreeMapNode fetchAndFillPerPartitionRowMap(YTsaurusClient client,
                                                        YPath targetFolder,
                                                        YTreeListNode listNodeResult) {
        YTreeMapNode actual = YTree.mapBuilder().buildMap();
        for (YTreeNode targetTableNode : listNodeResult.asList()) {
            String name = targetTableNode.stringValue();
            List<YTreeMapNode> fetchedRows = client.selectRows(SelectRowsRequest.builder()
                    .setQuery(String.format("SELECT * FROM [%s]", targetFolder.child(name).toStableString()))
                    .build()).get().getYTreeRows();
            YTreeListNode fetchedRowsList = YTree.listBuilder().buildList();
            fetchedRows.forEach(fetchedRowsList::add);
            actual.put(name, fetchedRowsList);
        }
        return actual;
    }
}
