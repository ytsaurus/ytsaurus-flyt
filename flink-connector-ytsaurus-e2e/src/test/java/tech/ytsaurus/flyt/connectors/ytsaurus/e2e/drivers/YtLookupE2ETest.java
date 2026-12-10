package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import lombok.SneakyThrows;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tech.ytsaurus.client.ApiServiceTransaction;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.CreateNode;
import tech.ytsaurus.client.request.ModifyRowsRequest;
import tech.ytsaurus.client.request.MountTable;
import tech.ytsaurus.client.request.SelectRowsRequest;
import tech.ytsaurus.client.request.StartTransaction;
import tech.ytsaurus.client.request.TransactionType;
import tech.ytsaurus.core.cypress.CypressNodeType;
import tech.ytsaurus.core.cypress.YPath;
import tech.ytsaurus.core.tables.ColumnSchema;
import tech.ytsaurus.core.tables.ColumnSortOrder;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.typeinfo.TiType;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeNode;

import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.FlinkE2EYTBaseTest;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.YTContainers;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.lookup.LookupTestData;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.lookup.LookupCache;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.lookup.YtLookupE2EJob;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.lookup.YtLookupE2EJobArgs;

import static org.assertj.core.api.Assertions.assertThat;

public class YtLookupE2ETest extends FlinkE2EYTBaseTest {
    private static final String LOOKUP_DIRECTORY = "//home/flyt-e2e/lookup";
    private static final Path PREFIX = Path.of("data/lookup/plain/");
    private static final TableSchema LOOKUP_TABLE_SCHEMA = TableSchema.builder()
            .add(ColumnSchema.builder("lookup_str_value", TiType.string())
                    .setSortOrder(ColumnSortOrder.ASCENDING)
                    .build())
            .add(ColumnSchema.builder("str_value_extended", TiType.string()).build())
            .build();

    private static Stream<Arguments> provideTestParameters() {
        return Stream.of(
                Arguments.of("small", LookupCache.FULL_SYNC),
                Arguments.of("small", LookupCache.PARTIAL_SYNC),
                Arguments.of("small", LookupCache.PARTIAL_ASYNC),
                Arguments.of("small", LookupCache.NONE_SYNC),
                Arguments.of("small", LookupCache.NONE_ASYNC)
        );
    }

    @BeforeAll
    @SneakyThrows
    static void createLookupTable() {
        YPath lookupFolder = YPath.simple(LOOKUP_DIRECTORY);
        YPath lookupTable = lookupFolder.child(lookupFolder.name());
        try (YTsaurusClient client = makeClient()) {
            client.createNode(CreateNode.builder()
                    .setType(CypressNodeType.TABLE)
                    .setRecursive(true)
                    .setPath(lookupTable)
                    .setAttributes(Map.of(
                            "dynamic", YTree.booleanNode(true),
                            "schema", LOOKUP_TABLE_SCHEMA.toYTree(),
                            "optimize_for", YTree.stringNode("lookup"),
                            "enable_dynamic_store_read", YTree.booleanNode(true)))
                    .build()).join();
            client.mountTableAndWaitTablets(MountTable.builder().setPath(lookupTable.toStableString()).build())
                    .join();

            try (ApiServiceTransaction transaction =
                         client.startTransaction(new StartTransaction(TransactionType.Tablet)).join()) {
                transaction.modifyRows(ModifyRowsRequest.builder()
                        .setTimeout(Duration.ofSeconds(10))
                        .setPath(lookupTable.toStableString())
                        .setSchema(LOOKUP_TABLE_SCHEMA)
                        .addInsert(List.of("1", "one"))
                        .addInsert(List.of("2", "two"))
                        .build()).join();
                transaction.commit().join();
            }
        }
        openYPathInUI(lookupTable);
    }

    @SneakyThrows
    @ParameterizedTest
    @MethodSource("provideTestParameters")
    public void testLookupPlain(String source, LookupCache lookupCache) {
        LookupTestData testData = LookupTestData.fromTestResources(PREFIX, source);

        YPath targetFolder = testLookup(testData, lookupCache);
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
        }
    }

    private YPath testLookup(LookupTestData testData, LookupCache lookupCache) {
        YPath targetFolder = YPath.simple(String.format("//home/flyt-e2e/%s/%s",
                testData.getPrefix(),
                UUID.randomUUID()));

        submitJobAndAwait(YtLookupE2EJob.class, YtLookupE2EJobArgs.builder()
                .cluster(YT.getProxyURLForDocker())
                .user(YTContainers.DEFAULT_USER)
                .targetFolder(targetFolder.toStableString())
                .sourceData(testData.getSource())
                .lookupPath(LOOKUP_DIRECTORY)
                .sourceSchema(testData.getSourceSchema())
                .targetSchema(testData.getTargetSchema())
                .targetSchemaYson(testData.getTargetSchemaYson())
                .lookupSchemaYson(testData.getLookupSchemaYson())
                .lookupCache(lookupCache)
                .build());
        return targetFolder;
    }
}
