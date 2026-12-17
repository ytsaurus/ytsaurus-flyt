package tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.request.StartTransaction;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.extractor.ManualCredentialsProvider;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueStartupMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueTrimmedOffsetPolicy;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.YtQueueEnumeratorState;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.YtQueueEnumeratorStateSerializer;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.split.YtQueueSplit;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.split.YtQueueSplitSerializer;
import tech.ytsaurus.flyt.connectors.ytsaurus.utils.YtUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.ASYNC_BUFFER_CAPACITY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.ASYNC_WORKER_COUNT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MAX_DATA_WEIGHT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MAX_ROW_COUNT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MOUNT_RETRY_DELAY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.POLL_BACKOFF;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueTestFixtures.split;

class YtQueueSourceTest {
    @Test
    void buildsWithDefaultsAndSurvivesFlinkSerialization() throws Exception {
        YtQueueSource<String> source = sourceBuilder().build();

        YtQueueSource<String> restored = InstantiationUtil.clone(
                source,
                getClass().getClassLoader());

        assertThat(restored.getBoundedness()).isEqualTo(Boundedness.CONTINUOUS_UNBOUNDED);
        assertThat(restored.getProducedType()).isEqualTo(Types.STRING);
        assertThat(restored.getSplitSerializer()).isInstanceOf(YtQueueSplitSerializer.class);
        assertThat(restored.getEnumeratorCheckpointSerializer())
                .isInstanceOf(YtQueueEnumeratorStateSerializer.class);
        assertThat(restored).extracting("trimmedOffsetPolicy")
                .isEqualTo(YtQueueTrimmedOffsetPolicy.FAIL);
        assertReaderOptions(
                restored,
                MAX_ROW_COUNT.defaultValue(),
                MAX_DATA_WEIGHT.defaultValue().getBytes(),
                POLL_BACKOFF.defaultValue(),
                MOUNT_RETRY_DELAY.defaultValue(),
                ASYNC_WORKER_COUNT.defaultValue(),
                ASYNC_BUFFER_CAPACITY.defaultValue());
    }

    @Test
    void validatesStartupModeAndOffsets() {
        assertThatThrownBy(() -> sourceBuilder()
                .startupMode(YtQueueStartupMode.SPECIFIC)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("specificOffsets");

        assertThatThrownBy(() -> sourceBuilder()
                .startupMode(YtQueueStartupMode.LATEST)
                .specificOffsets(List.of(0L))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("specificOffsets");

        assertThatThrownBy(() -> sourceBuilder()
                .startupMode(YtQueueStartupMode.SPECIFIC)
                .specificOffsets(List.of())
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("specificOffsets");

        assertThatThrownBy(() -> sourceBuilder()
                .startupMode(YtQueueStartupMode.SPECIFIC)
                .specificOffsets(List.of(0L, -1L))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("specificOffsets");

        assertThatThrownBy(() -> sourceBuilder()
                .startupMode(YtQueueStartupMode.SPECIFIC)
                .specificOffsets(Arrays.asList(0L, null))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("specificOffsets");
    }

    @Test
    void specificOffsetsSurviveFlinkSerialization() throws Exception {
        YtQueueSource<String> source = sourceBuilder()
                .startupMode(YtQueueStartupMode.SPECIFIC)
                .specificOffsets(List.of(10L, 20L, 30L))
                .build();

        YtQueueSource<String> restored = InstantiationUtil.clone(
                source,
                getClass().getClassLoader());

        assertThat(restored).extracting("specificOffsets")
                .isEqualTo(List.of(10L, 20L, 30L));
    }

    @Test
    void latestStartupModeSurvivesFlinkSerialization() throws Exception {
        YtQueueSource<String> source = sourceBuilder()
                .startupMode(YtQueueStartupMode.LATEST)
                .build();

        YtQueueSource<String> restored = InstantiationUtil.clone(
                source,
                getClass().getClassLoader());

        assertThat(restored).extracting("startupMode")
                .isEqualTo(YtQueueStartupMode.LATEST);
    }

    @Test
    void consumerPathSurvivesFlinkSerialization() throws Exception {
        YtQueueSource<String> source = sourceBuilder()
                .consumerPath("//home/test/consumer")
                .build();

        YtQueueSource<String> restored = InstantiationUtil.clone(
                source,
                getClass().getClassLoader());

        assertThat(restored).extracting("consumerPath")
                .isEqualTo("//home/test/consumer");
    }

    @ParameterizedTest
    @CsvSource({"//home/test/consumer, false", "bad-path, true"})
    void closesSharedEnumeratorClientOnceOnShutdownOrInitializationFailure(
            String consumerPath,
            boolean failInitialization) throws Exception {
        YTsaurusClient metadataClient = mock(YTsaurusClient.class);
        YtQueueSource<String> source = sourceBuilder().consumerPath(consumerPath).build();
        try (MockedStatic<YtUtils> ytUtils = mockStatic(YtUtils.class)) {
            ytUtils.when(() -> YtUtils.makeYtClient(anyString(), any(), anyBoolean()))
                    .thenReturn(metadataClient);
            if (failInitialization) {
                assertThatThrownBy(() -> source.createEnumerator(mock(SplitEnumeratorContext.class)))
                        .isInstanceOf(IllegalArgumentException.class);
            } else {
                SplitEnumerator<YtQueueSplit, YtQueueEnumeratorState> enumerator =
                        source.createEnumerator(mock(SplitEnumeratorContext.class));
                enumerator.close();
                enumerator.close();
            }

            ytUtils.verify(() -> YtUtils.makeYtClient(anyString(), any(), anyBoolean()));
            verify(metadataClient).close();
            verifyNoMoreInteractions(metadataClient);
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "//home/test/consumer")
    void registersCommitMetricsOnlyForConsumerReaders(String consumerPath) throws Exception {
        YTsaurusClient client = mock(YTsaurusClient.class);
        when(client.pullQueue(any())).thenReturn(new CompletableFuture<>());
        when(client.pullConsumer(any())).thenReturn(new CompletableFuture<>());
        when(client.startTransaction(any(StartTransaction.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("YT unavailable")));
        SourceReaderMetricGroup metrics = spy(UnregisteredMetricsGroup.createSourceReaderMetricGroup());
        Counter commitsSucceeded = mock(Counter.class);
        Counter commitsFailed = mock(Counter.class);
        when(metrics.counter("commitsSucceeded")).thenReturn(commitsSucceeded);
        when(metrics.counter("commitsFailed")).thenReturn(commitsFailed);
        YtQueueSource<String> source = sourceBuilder().consumerPath(consumerPath).build();

        try (MockedStatic<YtUtils> ytUtils = mockStatic(YtUtils.class)) {
            ytUtils.when(() -> YtUtils.makeYtClient(anyString(), any(), anyBoolean())).thenReturn(client);
            try (SourceReader<String, YtQueueSplit> reader = source.createReader(
                    new TestingReaderContext(new Configuration(), metrics))) {
                reader.addSplits(List.of(split("queue-id", 0, 10)));
                reader.snapshotState(1);
                reader.notifyCheckpointComplete(1);
                if (consumerPath != null) {
                    verify(commitsFailed, timeout(2_000)).inc();
                }
            }

            if (consumerPath == null) {
                verify(metrics, never()).counter("commitsSucceeded");
                verify(metrics, never()).counter("commitsFailed");
                verify(client, never()).startTransaction(any(StartTransaction.class));
            } else {
                verify(metrics).counter("commitsSucceeded");
                verify(metrics).counter("commitsFailed");
            }
            verifyNoMoreInteractions(commitsSucceeded, commitsFailed);
            verify(client).close();
        }
    }

    @Test
    void rejectsExplicitStartupOptionsWithConsumerPath() {
        assertThatThrownBy(() -> sourceBuilder()
                .consumerPath("//home/test/consumer")
                .startupMode(YtQueueStartupMode.EARLIEST)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be configured with consumerPath");

        assertThatThrownBy(() -> sourceBuilder()
                .consumerPath("//home/test/consumer")
                .specificOffsets(List.of(10L))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be configured with consumerPath");
    }

    @Test
    void rejectsBlankConsumerPath() {
        assertThatThrownBy(() -> sourceBuilder()
                .consumerPath(" ")
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("consumerPath must not be blank");
    }

    @Test
    void trimmedOffsetPolicySurvivesFlinkSerialization() throws Exception {
        YtQueueSource<String> source = sourceBuilder()
                .trimmedOffsetPolicy(YtQueueTrimmedOffsetPolicy.SKIP)
                .build();

        YtQueueSource<String> restored = InstantiationUtil.clone(
                source,
                getClass().getClassLoader());

        assertThat(restored).extracting("trimmedOffsetPolicy")
                .isEqualTo(YtQueueTrimmedOffsetPolicy.SKIP);
    }

    @Test
    void rejectsNullTrimmedOffsetPolicyInBuilder() {
        assertThatThrownBy(() -> sourceBuilder().trimmedOffsetPolicy(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Trimmed offset policy must not be null");
    }

    @Test
    void rejectsDiscoveryIntervalBelowOneMillisecond() {
        assertThatThrownBy(() -> sourceBuilder()
                .discoveryInterval(Duration.ofNanos(1))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one millisecond");
    }

    @Test
    void delegatesReaderOptionsAndSurvivesFlinkSerialization() throws Exception {
        YtQueueReaderOptions readerOptions =
                new YtQueueReaderOptions(101, 2048, Duration.ofSeconds(2), Duration.ofMillis(750), 3, 5);
        YtQueueSource<String> source = sourceBuilder()
                .readerOptions(readerOptions)
                .build();

        YtQueueSource<String> restored = InstantiationUtil.clone(
                source,
                getClass().getClassLoader());

        assertReaderOptions(restored, 101, 2048, Duration.ofSeconds(2), Duration.ofMillis(750), 3, 5);
    }

    @Test
    void appliesMountRetryDelayAndReaderOptionsInCallOrder() {
        Duration poll = Duration.ofMillis(80);
        Duration retry = Duration.ofMillis(350);
        YtQueueReaderOptions options = new YtQueueReaderOptions(25, 4096, poll, retry, 2, 4);
        Duration override = Duration.ofSeconds(3);

        assertReaderOptions(sourceBuilder().readerOptions(options).mountRetryDelay(override).build(),
                25, 4096, poll, override, 2, 4);
        assertReaderOptions(sourceBuilder().mountRetryDelay(override).readerOptions(options).workerCount(5).build(),
                25, 4096, poll, retry, 5, 4);
    }

    private static void assertReaderOptions(
            YtQueueSource<?> source,
            int maxRows,
            long maxDataWeightBytes,
            Duration emptyPollBackoff,
            Duration mountRetryDelay,
            int workerCount,
            int bufferCapacity) {
        assertThat(source).extracting(
                        "readerOptions.maxRows",
                        "readerOptions.maxDataWeightBytes",
                        "readerOptions.emptyPollBackoff",
                        "readerOptions.mountRetryDelay",
                        "readerOptions.workerCount",
                        "readerOptions.bufferCapacity")
                .containsExactly(
                        maxRows,
                        maxDataWeightBytes,
                        emptyPollBackoff,
                        mountRetryDelay,
                        workerCount,
                        bufferCapacity);
    }

    @Test
    void builderPassesUseTls() {
        assertThat(sourceBuilder().build()).extracting("useTls").isEqualTo(false);
        assertThat(sourceBuilder().useTls(true).build()).extracting("useTls").isEqualTo(true);
    }

    private static YtQueueSource.Builder<String> sourceBuilder() {
        return YtQueueSource.<String>builder()
                .proxy("localhost:9013")
                .queuePath("//tmp/queue")
                .credentialsProvider(new ManualCredentialsProvider("test-user", "test-token"))
                .recordDeserializer((row, schema) -> row.toString())
                .producedType(Types.STRING);
    }
}
