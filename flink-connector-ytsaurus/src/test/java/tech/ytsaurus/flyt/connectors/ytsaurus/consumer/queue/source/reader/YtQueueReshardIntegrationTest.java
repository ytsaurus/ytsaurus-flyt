package tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.reader;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tech.ytsaurus.client.ApiServiceTransaction;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.CreateNode;
import tech.ytsaurus.client.request.ModifyRowsRequest;
import tech.ytsaurus.client.request.MountTable;
import tech.ytsaurus.client.request.RemoveNode;
import tech.ytsaurus.client.request.ReshardTable;
import tech.ytsaurus.client.request.StartTransaction;
import tech.ytsaurus.client.request.TabletRangeOptions;
import tech.ytsaurus.client.request.UnmountTable;
import tech.ytsaurus.core.cypress.CypressNodeType;
import tech.ytsaurus.core.cypress.YPath;
import tech.ytsaurus.core.tables.ColumnValueType;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.ysontree.YTree;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.OAuthCredentialsConfig;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueStartupMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueErrors;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueReaderOptions;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.YtQueueSplitEnumerator;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.initializer.YTsaurusQueueOffsetInitializer;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.metadata.YTsaurusQueueMetadataProvider;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.model.YtQueueBatch;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.model.YtQueuePullRequest;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.model.YtQueueRawRecord;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.split.YtQueueSplit;
import tech.ytsaurus.flyt.connectors.ytsaurus.utils.YtUtils;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs against a local YTsaurus instance with authentication disabled. */
@EnabledIfEnvironmentVariable(named = "YT_QUEUE_TEST_PROXY", matches = "(localhost|127[.]0[.]0[.]1):[0-9]+")
@Timeout(180)
class YtQueueReshardIntegrationTest {
    private static final int ROWS = 512;
    private static final int BATCH_SIZE = 4;
    private static final int BUFFER_CAPACITY = 1;
    private static final TableSchema SCHEMA = TableSchema.builder()
            .addValue("id", ColumnValueType.INT64).build();
    private final String proxy = System.getenv("YT_QUEUE_TEST_PROXY");
    private final String path = "//tmp/flyt-reshard-" + UUID.randomUUID();
    private final TestingSplitEnumeratorContext<YtQueueSplit> context = new TestingSplitEnumeratorContext<>(1);
    private final int[] next = new int[4];
    private final AtomicInteger emptyPulls = new AtomicInteger();
    private final CompletableFuture<Long> firstUnmountedOffset = new CompletableFuture<>();
    private volatile CountDownLatch unavailable;

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void keepsBackloggedPartitionsAcrossRemountAndGrowth(int workers) throws Exception {
        try (YTsaurusClient client = newClient()) {
            client.createNode(CreateNode.builder().setPath(YPath.simple(path)).setType(CypressNodeType.TABLE)
                    .setAttributes(Map.of("dynamic", YTree.booleanNode(true), "schema", SCHEMA.toYTree(),
                            "tablet_count", YTree.integerNode(2),
                            "expiration_time", YTree.stringNode(Instant.now().truncatedTo(ChronoUnit.MILLIS)
                                    .plusSeconds(3600).toString())))
                    .build()).get(30, TimeUnit.SECONDS);
            System.out.println("Created temporary queue " + path);
            try {
                mount(client);
                writeBacklog(client, 0, 2);
                exerciseSource(client, workers);
            } finally {
                try {
                    if (!"unmounted".equals(client.getNode(path + "/@tablet_state").get(15, TimeUnit.SECONDS)
                            .stringValue())) {
                        client.unmountTableAndWaitTablets(UnmountTable.builder().setPath(path).build())
                                .get(45, TimeUnit.SECONDS);
                    }
                } finally {
                    client.removeNode(RemoveNode.builder().setPath(YPath.simple(path)).build())
                            .get(30, TimeUnit.SECONDS);
                    System.out.println("Removed temporary queue " + path);
                }
            }
        }
    }

    private YTsaurusClient newClient() {
        return YtUtils.makeYtClient(proxy, new OAuthCredentialsConfig("root", "local-test"), false);
    }

    private void exerciseSource(YTsaurusClient client, int workers) throws Exception {
        ExecutorService fetcher = Executors.newSingleThreadExecutor();
        AtomicInteger discovered = new AtomicInteger();
        AtomicInteger initialized = new AtomicInteger();
        try (YTsaurusQueueOffsetInitializer initializer =
                     new YTsaurusQueueOffsetInitializer(newClient(), path, YtQueueStartupMode.EARLIEST);
             YtQueueSplitEnumerator enumerator = new YtQueueSplitEnumerator(context,
                     new YTsaurusQueueMetadataProvider(newClient(), path), (metadata, indexes) -> {
                         discovered.set(metadata.getPartitionCount());
                         Map<Integer, Long> offsets = initializer.getInitialOffsets(metadata, indexes);
                         initialized.set(metadata.getPartitionCount());
                         return offsets;
                     }, 1000);
             YtQueueSplitReader reader = new YtQueueSplitReader(() -> new ObservedPuller(client),
                     new YtQueueReaderOptions(BATCH_SIZE, 65536, Duration.ofMillis(250), workers, BUFFER_CAPACITY))) {
            context.registerReader(0, "localhost");
            enumerator.start();
            discover(reader, 0, 2);
            readUntil(reader, 2, 12);
            exercisePartialUnmount(client, reader, workers);
            for (int partitions : List.of(2, 4)) {
                client.unmountTableAndWaitTablets(UnmountTable.builder().setPath(path).build())
                        .get(45, TimeUnit.SECONDS);
                // Drain bounded prefetch. The worker must actually reach the unavailable tablet.
                unavailable = new CountDownLatch(3);
                int target = Math.max(next[0], next[1]) + 32;
                var recovery = fetcher.submit(() -> {
                    readUntil(reader, 2, target);
                    return null;
                });
                if (!unavailable.await(15, TimeUnit.SECONDS)) {
                    if (recovery.isDone()) {
                        recovery.get();
                    }
                    throw new AssertionError("Reader did not observe repeated unmounted-tablet errors");
                }
                assertThat(recovery).isNotDone();
                if (partitions == 4) {
                    client.reshardTable(ReshardTable.builder().setPath(path).setTabletCount(4).build())
                            .get(30, TimeUnit.SECONDS);
                    context.triggerAllActions();
                    assertThat(discovered).hasValue(4);
                    // Some servers already return offsets before mount. Others report a transient cell error.
                    assertThat(context.getSplitAssignments().get(0).getAssignedSplits()).hasSize(initialized.get());
                }
                mount(client);
                recovery.get(30, TimeUnit.SECONDS);
                if (partitions == 4) {
                    writeBacklog(client, 2, 4);
                }
                discover(reader, 2, partitions);
                System.out.println("Recovered with " + partitions + " partitions, next offsets " + Arrays.toString(next));
            }
            int[] beforeGrowth = next.clone();
            readUntil(reader, 4, 48);
            assertThat(next[0]).isGreaterThan(beforeGrowth[0]);
            assertThat(next[1]).isGreaterThan(beforeGrowth[1]);
            for (int offset : next) {
                assertThat(offset).isBetween(1, ROWS - 1);
            }
            assertThat(emptyPulls).hasValue(0);
            System.out.println("Verified contiguous prefixes " + Arrays.toString(next) + ", no empty pulls");
        } finally {
            fetcher.shutdownNow();
        }
    }

    private void exercisePartialUnmount(
            YTsaurusClient client, YtQueueSplitReader reader, int workers) throws Exception {
        TabletRangeOptions first = new TabletRangeOptions(0, 0);
        client.unmountTable(UnmountTable.builder().setPath(path).setTabletRangeOptions(first).build())
                .get(30, TimeUnit.SECONDS);
        // The table-wide state stays mixed while its second tablet serves reads.
        CommonTestUtils.waitUtil(() -> "unmounted".equals(client.getNode(path + "/@tablets/0/state").join()
                        .stringValue()), Duration.ofSeconds(30), Duration.ofMillis(100), "Tablet 0 did not unmount");

        int prefetched = (BUFFER_CAPACITY + workers) * BATCH_SIZE;
        int before = next[0];
        int drainLimit = next[1] + prefetched;
        readUntil(reader, () -> firstUnmountedOffset.isDone() || next[1] > drainLimit);
        long failedOffset = firstUnmountedOffset.get(15, TimeUnit.SECONDS);
        assertThat(failedOffset).isBetween((long) before, (long) before + prefetched);

        // Require fresh pulls from tablet 1 after the failed request, beyond all possible prefetch.
        int healthyStart = next[1];
        readUntil(reader, () -> next[1] > healthyStart + prefetched);
        assertThat((long) next[0]).isEqualTo(failedOffset);
        assertThat(next[1]).isLessThan(ROWS);
        System.out.println("Tablet 0 unavailable at " + failedOffset + ", tablet 1 advanced from "
                + healthyStart + " to " + next[1]);

        // Keep the healthy tablet backlogged while waiting for the retry on tablet 0.
        YtQueueSplit healthy = context.getSplitAssignments().get(0).getAssignedSplits().stream()
                .filter(split -> split.getPartitionIndex() == 1).findFirst().orElseThrow();
        reader.pauseOrResumeSplits(List.of(healthy), List.of());
        try {
            client.mountTableAndWaitTablets(MountTable.builder().setPath(path).setTabletRangeOptions(first).build())
                    .get(45, TimeUnit.SECONDS);
            readUntil(reader, () -> next[0] > failedOffset);
        } finally {
            reader.pauseOrResumeSplits(List.of(), List.of(healthy));
        }
    }

    private void discover(YtQueueSplitReader reader, int oldCount, int count) {
        context.triggerAllActions();
        List<YtQueueSplit> assigned = context.getSplitAssignments().get(0).getAssignedSplits();
        assertThat(assigned).hasSize(count);
        if (count > oldCount) {
            reader.handleSplitsChanges(new SplitsAddition<>(List.copyOf(assigned.subList(oldCount, count))));
        }
    }

    private void readUntil(YtQueueSplitReader reader, int partitions, int minimum) throws Exception {
        readUntil(reader, () -> Arrays.stream(next, 0, partitions).min().orElseThrow() >= minimum);
    }

    private void readUntil(YtQueueSplitReader reader, BooleanSupplier done) throws Exception {
        while (!done.getAsBoolean()) {
            RecordsWithSplitIds<YtQueueRawRecord> batch = reader.fetch();
            assertThat(batch.nextSplit()).isNotNull();
            do {
                YtQueueRawRecord record;
                while ((record = batch.nextRecordFromSplit()) != null) {
                    int partition = record.getPartitionIndex();
                    long offset = next[partition]++;
                    assertThat(record.getOffset()).isEqualTo(offset);
                    int column = record.getSchema().findColumn("id");
                    assertThat(record.getRow().getValues().get(column).longValue()).isEqualTo(partition * ROWS + offset);
                }
            } while (batch.nextSplit() != null);
        }
    }

    private void mount(YTsaurusClient client) throws Exception {
        client.mountTableAndWaitTablets(MountTable.builder().setPath(path).build()).get(45, TimeUnit.SECONDS);
    }

    private void writeBacklog(YTsaurusClient client, int first, int end) throws Exception {
        TableSchema writeSchema = TableSchema.builder()
                .addValue("id", ColumnValueType.INT64).addValue("$tablet_index", ColumnValueType.INT64).build().toWrite();
        ModifyRowsRequest.Builder request = ModifyRowsRequest.builder().setPath(path).setSchema(writeSchema);
        for (long partition = first; partition < end; partition++) {
            for (int i = 0; i < ROWS; i++) {
                request.addInsert(List.of(partition * ROWS + i, partition));
            }
        }
        try (ApiServiceTransaction tx = client.startTransaction(StartTransaction.tablet()).get(20, TimeUnit.SECONDS)) {
            tx.modifyRows(request.build()).get(20, TimeUnit.SECONDS);
            tx.commit().get(20, TimeUnit.SECONDS);
        }
    }

    private class ObservedPuller implements YtQueuePuller {
        private final DirectYtQueuePuller delegate;

        ObservedPuller(YTsaurusClient client) {
            delegate = new DirectYtQueuePuller(client, path, null, null);
        }

        @Override
        public CompletableFuture<YtQueueBatch> pull(YtQueuePullRequest request) {
            return delegate.pull(request).whenComplete((batch, error) -> {
                if (batch != null && batch.getRows().isEmpty()) {
                    emptyPulls.incrementAndGet();
                }
                if (YtQueueErrors.isTabletNotMounted(error)) {
                    if (request.getPartitionIndex() == 0) {
                        firstUnmountedOffset.complete(request.getOffset());
                    }
                    if (unavailable != null) {
                        unavailable.countDown();
                    }
                }
            });
        }

        @Override
        public void wakeUp() {
            delegate.wakeUp();
        }

        @Override
        public void close() throws Exception {
            delegate.close();
        }
    }
}
