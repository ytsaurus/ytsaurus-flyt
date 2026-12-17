package tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.reader;

import java.io.IOException;
import java.time.Duration;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.metrics.SimpleCounter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import tech.ytsaurus.client.ApiServiceClient;
import tech.ytsaurus.client.ApiServiceTransaction;
import tech.ytsaurus.client.request.AdvanceConsumer;
import tech.ytsaurus.client.request.PullConsumer;
import tech.ytsaurus.client.request.StartTransaction;
import tech.ytsaurus.client.rows.QueueRowset;
import tech.ytsaurus.client.rows.UnversionedRow;
import tech.ytsaurus.client.rows.UnversionedRowset;
import tech.ytsaurus.core.tables.TableSchema;

import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.YtQueueRecordDeserializer;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueTrimmedOffsetPolicy;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueReaderOptions;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.model.YtQueueBatch;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.model.YtQueuePullRequest;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.split.YtQueueSplit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.apache.flink.connector.base.source.reader.SourceReaderOptions.SOURCE_READER_CLOSE_TIMEOUT;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueTestFixtures.nestedYtError;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueTestFixtures.split;

class YtQueueSourceReaderTest {
    @Test
    void consumerCheckpointsOnlyEmittedRowsWhileNextPullWaitsForMount() throws Exception {
        ApiServiceClient client = mock(ApiServiceClient.class);
        ApiServiceTransaction transaction = successfulTransaction();
        when(client.startTransaction(any(StartTransaction.class)))
                .thenReturn(CompletableFuture.completedFuture(transaction));
        CountDownLatch unavailable = new CountDownLatch(1);
        CompletableFuture<QueueRowset> retriedPull = new CompletableFuture<>();
        when(client.pullConsumer(any()))
                .thenReturn(CompletableFuture.completedFuture(new QueueRowset(
                        new UnversionedRowset(queueSchema(), List.of(queueRow(), queueRow(), queueRow())), 7)))
                .thenAnswer(ignored -> {
                    unavailable.countDown();
                    return CompletableFuture.failedFuture(nestedYtError(1702));
                })
                .thenReturn(retriedPull)
                .thenAnswer(ignored -> new CompletableFuture<QueueRowset>());

        try (YtQueueSourceReader<String> reader = consumerReader(client)) {
            reader.addSplits(List.of(split("queue-id", 0, 7)));
            TestingReaderOutput<String> output = new TestingReaderOutput<>();
            reader.isAvailable().get(5, TimeUnit.SECONDS);
            reader.pollNext(output);
            assertThat(unavailable.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(reader.snapshotState(1)).containsExactly(split("queue-id", 0, 8));
            reader.notifyCheckpointComplete(1);
            ArgumentCaptor<AdvanceConsumer> advance = ArgumentCaptor.forClass(AdvanceConsumer.class);
            verify(transaction, timeout(5_000)).advanceConsumer(advance.capture());
            assertThat(advance.getValue()).extracting("newOffset").isEqualTo(8L);

            retriedPull.complete(new QueueRowset(
                    new UnversionedRowset(queueSchema(), List.of(queueRow(), queueRow())), 10));
            assertTimeoutPreemptively(Duration.ofSeconds(8), () -> {
                while (output.getEmittedRecords().size() < 5) {
                    reader.isAvailable().get(5, TimeUnit.SECONDS);
                    reader.pollNext(output);
                }
            });
            ArgumentCaptor<PullConsumer> pulls = ArgumentCaptor.forClass(PullConsumer.class);
            verify(client, atLeastOnce()).pullConsumer(pulls.capture());
            assertThat(pulls.getAllValues().get(1).getArgumentsLogString()).contains("offset: 10;");
            assertThat(pulls.getAllValues().get(2).getArgumentsLogString()).contains("offset: 10;");
            assertThat(reader.snapshotState(2)).containsExactly(split("queue-id", 0, 12));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void consumerKeepsReadingDuringCommitAndRestoresSnapshotOffset(boolean failFirstCommit) throws Exception {
        ApiServiceClient client = mock(ApiServiceClient.class);
        ApiServiceTransaction firstTransaction = successfulTransaction();
        ApiServiceTransaction secondTransaction = successfulTransaction();
        CompletableFuture<Void> firstCommit = new CompletableFuture<>();
        when(firstTransaction.commit()).thenReturn(firstCommit);
        when(client.startTransaction(any(StartTransaction.class)))
                .thenReturn(CompletableFuture.completedFuture(firstTransaction))
                .thenReturn(CompletableFuture.completedFuture(secondTransaction));
        when(client.pullConsumer(any()))
                .thenReturn(CompletableFuture.completedFuture(new QueueRowset(
                        new UnversionedRowset(queueSchema(), List.of(queueRow(), queueRow(), queueRow())), 1)))
                .thenAnswer(ignored -> new CompletableFuture<QueueRowset>());
        List<YtQueueSplit> checkpoint;
        try (YtQueueSourceReader<String> reader = consumerReader(client)) {
            reader.addSplits(List.of(split("queue-id", 0, 1)));
            reader.isAvailable().get(2, TimeUnit.SECONDS);
            TestingReaderOutput<String> output = new TestingReaderOutput<>();
            reader.pollNext(output);
            checkpoint = reader.snapshotState(1);
            try {
                assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
                    reader.notifyCheckpointComplete(1);
                    verify(firstTransaction, timeout(2_000)).commit();
                    reader.pollNext(output);
                    assertThat(reader.snapshotState(2)).extracting(YtQueueSplit::getNextOffset).containsExactly(3L);
                    reader.notifyCheckpointComplete(2);
                    assertThat(firstCommit).isNotDone();
                });
            } finally {
                if (failFirstCommit) {
                    firstCommit.completeExceptionally(new IOException("commit failed"));
                } else {
                    firstCommit.complete(null);
                }
            }
            verify(secondTransaction, timeout(2_000)).close();
            ArgumentCaptor<AdvanceConsumer> advances = ArgumentCaptor.forClass(AdvanceConsumer.class);
            verify(firstTransaction).advanceConsumer(advances.capture());
            verify(secondTransaction).advanceConsumer(advances.capture());
            verify(firstTransaction).commit();
            verify(firstTransaction).close();
            verify(secondTransaction).commit();
            assertThat(advances.getAllValues()).extracting("newOffset").containsExactly(2L, 3L);
            assertThat(checkpoint).extracting(YtQueueSplit::getNextOffset).containsExactly(2L);
            assertThat(output.getEmittedRecords()).hasSize(2);
        }

        ApiServiceClient restoredClient = mock(ApiServiceClient.class);
        when(restoredClient.pullConsumer(any()))
                .thenReturn(CompletableFuture.completedFuture(new QueueRowset(
                        new UnversionedRowset(queueSchema(), List.of(queueRow())), 2)))
                .thenAnswer(ignored -> new CompletableFuture<QueueRowset>());
        try (YtQueueSourceReader<String> restored = consumerReader(restoredClient)) {
            restored.addSplits(checkpoint);
            restored.isAvailable().get(2, TimeUnit.SECONDS);
            TestingReaderOutput<String> output = new TestingReaderOutput<>();
            restored.pollNext(output);

            ArgumentCaptor<PullConsumer> pulls = ArgumentCaptor.forClass(PullConsumer.class);
            verify(restoredClient, atLeastOnce()).pullConsumer(pulls.capture());
            assertThat(pulls.getAllValues().get(0).getArgumentsLogString()).contains("offset: 2");
            assertThat(output.getEmittedRecords()).containsExactly("record");
            assertThat(restored.snapshotState(3)).extracting(YtQueueSplit::getNextOffset).containsExactly(3L);
        }
    }

    private static YtQueueSourceReader<String> consumerReader(ApiServiceClient client) throws Exception {
        YtQueuePullerFactory factory =
                () -> new DirectYtQueuePuller(client, "//home/test/queue", "//home/test/consumer", null);
        return new YtQueueSourceReader<>(
                factory,
                (row, schema) -> "record",
                () -> new YtQueueSplitReader(factory, readerOptions(), YtQueueTrimmedOffsetPolicy.FAIL,
                        Duration.ofMillis(50)),
                new Configuration(),
                new TestingReaderContext(),
                new YTsaurusQueueConsumerOffsetCommitter(
                        client, "//home/test/consumer", "//home/test/queue",
                        new SimpleCounter(), new SimpleCounter(), SOURCE_READER_CLOSE_TIMEOUT.defaultValue()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void fatalCommitFailureWakesIdleReaderAndFailsPolling(boolean interrupted) throws Exception {
        RecordingCommitter committer = new RecordingCommitter();
        Throwable failure = new AssertionError("fatal commit failure");
        if (interrupted) {
            failure = new InterruptedException("commit interrupted");
        }
        Throwable expectedFailure = failure;
        try (YtQueueSourceReader<String> reader = new YtQueueSourceReader<>(
                new TrackingPullerFactory(),
                (row, schema) -> "record",
                readerOptions(),
                YtQueueTrimmedOffsetPolicy.FAIL,
                new Configuration(),
                new TestingReaderContext(),
                committer)) {
            TestingReaderOutput<String> output = new TestingReaderOutput<>();
            assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
            CompletableFuture<Void> available = reader.isAvailable();
            assertThat(available).isNotDone();

            committer.failureFuture.completeExceptionally(failure);

            available.get(2, TimeUnit.SECONDS);
            assertThatThrownBy(() -> reader.pollNext(output))
                    .isInstanceOf(ExecutionException.class)
                    .satisfies(thrown -> assertThat(thrown.getCause()).isSameAs(expectedFailure));
        }
    }

    private static ApiServiceTransaction successfulTransaction() {
        ApiServiceTransaction transaction = mock(ApiServiceTransaction.class);
        when(transaction.advanceConsumer(any(AdvanceConsumer.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(transaction.commit()).thenReturn(CompletableFuture.completedFuture(null));
        return transaction;
    }

    @Test
    void snapshotAdvancesOnlyThroughEmittedPartOfFetchedBatch() throws Exception {
        TableSchema schema = queueSchema();
        List<Long> offsets = List.of(1L, 2L, 3L, 4L, 5L, 6L);
        List<UnversionedRow> rows = offsets.stream()
                .map(ignored -> queueRow())
                .collect(Collectors.toList());
        Map<UnversionedRow, String> values = new IdentityHashMap<>();
        for (int index = 0; index < rows.size(); index++) {
            values.put(rows.get(index), "record-" + offsets.get(index));
        }
        OneBatchPuller puller = new OneBatchPuller(new YtQueueBatch(
                schema,
                1,
                rows));
        RecordingCommitter committer = new RecordingCommitter();
        YtQueueSourceReader<String> reader = new YtQueueSourceReader<>(
                () -> puller,
                (row, ignoredSchema) -> values.get(row),
                readerOptions(),
                new Configuration(),
                new TestingReaderContext(),
                committer
        );
        TestingReaderOutput<String> output = new TestingReaderOutput<>();
        reader.addSplits(List.of(split("queue-id", 0, 1)));

        try {
            reader.isAvailable().get(2, TimeUnit.SECONDS);
            List<Long> expectedNextOffsets = List.of(2L, 3L, 4L, 5L, 6L, 7L);
            for (int index = 0; index < rows.size(); index++) {
                reader.pollNext(output);

                List<YtQueueSplit> snapshot = reader.snapshotState(index + 1L);
                assertThat(snapshot)
                        .extracting(YtQueueSplit::getNextOffset)
                        .containsExactly(expectedNextOffsets.get(index));
                assertThat(committer.lastSnapshot)
                        .extracting(YtQueueSplit::getNextOffset)
                        .containsExactly(expectedNextOffsets.get(index));
            }
            assertThat(output.getEmittedRecords()).containsExactly(
                    "record-1",
                    "record-2",
                    "record-3",
                    "record-4",
                    "record-5",
                    "record-6");
            reader.notifyCheckpointComplete(6);
            reader.notifyCheckpointAborted(5);
            assertThat(committer.completedCheckpoints).containsExactly(6L);
            assertThat(committer.abortedCheckpoints).containsExactly(5L);
        } finally {
            reader.close();
        }
        assertThat(puller.closed).isTrue();
        assertThat(committer.closed).isTrue();
    }

    @Test
    void closesPullerFactoryWithoutAssignedSplits() throws Exception {
        TrackingPullerFactory pullerFactory = new TrackingPullerFactory();
        YtQueueSourceReader<String> reader = new YtQueueSourceReader<>(
                pullerFactory,
                (row, schema) -> row.toString(),
                readerOptions(),
                new Configuration(),
                new TestingReaderContext());

        reader.close();

        assertThat(pullerFactory.closed).isTrue();
        assertThat(pullerFactory.createdPullers).isZero();
    }

    @Test
    void closesWorkerPullerAndCommitterBeforeSharedFactory() throws Exception {
        OrderTrackingPullerFactory pullerFactory = new OrderTrackingPullerFactory();
        YtQueueOffsetCommitter committer = mock(YtQueueOffsetCommitter.class);
        when(committer.getFailureFuture()).thenReturn(new CompletableFuture<>());
        doAnswer(ignored -> {
            pullerFactory.closeOrder.add("committer");
            return null;
        }).when(committer).close();
        YtQueueSourceReader<String> reader = new YtQueueSourceReader<>(
                pullerFactory,
                (row, schema) -> row.toString(),
                readerOptions(),
                YtQueueTrimmedOffsetPolicy.FAIL,
                new Configuration(),
                new TestingReaderContext(),
                committer);
        reader.addSplits(List.of(split("queue-id", 0, 0)));
        assertThat(pullerFactory.pullStarted.await(2, TimeUnit.SECONDS)).isTrue();

        reader.close();

        assertThat(pullerFactory.closeOrder).containsExactly("puller", "committer", "factory");
    }

    @Test
    void closesPullerFactoryWhenDeserializerOpenFails() {
        TrackingPullerFactory pullerFactory = new TrackingPullerFactory();
        YtQueueRecordDeserializer<String> deserializer = new YtQueueRecordDeserializer<>() {
            @Override
            public void open(SourceReaderContext context) throws Exception {
                throw new IOException("open failed");
            }

            @Override
            public String deserialize(UnversionedRow row, TableSchema schema) {
                return row.toString();
            }
        };

        assertThatThrownBy(() -> new YtQueueSourceReader<>(
                pullerFactory,
                deserializer,
                readerOptions(),
                new Configuration(),
                new TestingReaderContext()))
                .isInstanceOf(IOException.class)
                .hasMessage("open failed");
        assertThat(pullerFactory.closed).isTrue();
        assertThat(pullerFactory.createdPullers).isZero();
    }

    private static final class OneBatchPuller implements YtQueuePuller {
        private final YtQueueBatch batch;
        private CompletableFuture<YtQueueBatch> inFlight;
        private boolean first = true;
        private volatile boolean closed;

        private OneBatchPuller(YtQueueBatch batch) {
            this.batch = batch;
        }

        @Override
        public synchronized CompletableFuture<YtQueueBatch> pull(YtQueuePullRequest request) {
            if (first) {
                first = false;
                return CompletableFuture.completedFuture(batch);
            }
            inFlight = new CompletableFuture<>();
            return inFlight;
        }

        @Override
        public synchronized void wakeUp() {
            if (inFlight != null) {
                inFlight.cancel(true);
            }
        }

        @Override
        public void close() {
            closed = true;
            wakeUp();
        }
    }

    private static TableSchema queueSchema() {
        return TableSchema.builder().build();
    }

    private static YtQueueReaderOptions readerOptions() {
        return new YtQueueReaderOptions(100, 1024, Duration.ofSeconds(1), 1, 2);
    }

    private static UnversionedRow queueRow() {
        return new UnversionedRow(List.of());
    }

    private static final class RecordingCommitter implements YtQueueOffsetCommitter {
        private List<YtQueueSplit> lastSnapshot = List.of();
        private final CompletableFuture<Void> failureFuture = new CompletableFuture<>();
        private final List<Long> completedCheckpoints = new CopyOnWriteArrayList<>();
        private final List<Long> abortedCheckpoints = new CopyOnWriteArrayList<>();
        private boolean closed;

        @Override
        public void snapshotState(long checkpointId, List<YtQueueSplit> splits) {
            lastSnapshot = splits;
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            completedCheckpoints.add(checkpointId);
        }

        @Override
        public void notifyCheckpointAborted(long checkpointId) {
            abortedCheckpoints.add(checkpointId);
        }

        @Override
        public CompletableFuture<Void> getFailureFuture() {
            return failureFuture;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static final class TrackingPullerFactory implements YtQueuePullerFactory {
        private int createdPullers;
        private boolean closed;

        @Override
        public YtQueuePuller get() {
            createdPullers++;
            TableSchema schema = queueSchema();
            return new OneBatchPuller(new YtQueueBatch(
                    schema,
                    0,
                    List.of()));
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static final class OrderTrackingPullerFactory implements YtQueuePullerFactory {
        private final CountDownLatch pullStarted = new CountDownLatch(1);
        private final List<String> closeOrder = new CopyOnWriteArrayList<>();

        @Override
        public YtQueuePuller get() {
            return new YtQueuePuller() {
                private final CompletableFuture<YtQueueBatch> inFlight = new CompletableFuture<>();

                @Override
                public CompletableFuture<YtQueueBatch> pull(YtQueuePullRequest request) {
                    pullStarted.countDown();
                    return inFlight;
                }

                @Override
                public void wakeUp() {
                    inFlight.cancel(true);
                }

                @Override
                public void close() {
                    closeOrder.add("puller");
                }
            };
        }

        @Override
        public void close() {
            closeOrder.add("factory");
        }
    }
}
