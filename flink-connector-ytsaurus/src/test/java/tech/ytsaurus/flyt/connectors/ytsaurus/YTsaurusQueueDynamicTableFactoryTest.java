package tech.ytsaurus.flyt.connectors.ytsaurus;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueReadMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueStartupMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueTrimmedOffsetPolicy;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueSource;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.table.YtQueueColumnValueDeserializer;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.table.YtQueueDynamicTableSource;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.table.YtQueueRowDataDeserializer;
import tech.ytsaurus.flyt.formats.yson.YsonFormatFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.CREDENTIALS_SOURCE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.CONSUMER_PATH;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.PARTITION_DISCOVERY_INTERVAL;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.SPECIFIC_OFFSETS;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.CODEC_COLUMN;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.READ_MODE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.STARTUP_MODE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.VALUE_COLUMN;

class YTsaurusQueueDynamicTableFactoryTest {
    @Test
    void discoversFactoryByQueueIdentifier() {
        DynamicTableSourceFactory factory = FactoryUtil.discoverFactory(
                getClass().getClassLoader(),
                DynamicTableSourceFactory.class,
                YTsaurusQueueDynamicTableFactory.IDENTIFIER);

        assertThat(factory).isInstanceOf(YTsaurusQueueDynamicTableFactory.class);
    }

    @Test
    void createsSourceFromSqlOptions() {
        Map<String, String> options = validSqlOptions();
        options.put("scan.startup.mode", "SPECIFIC");
        options.put("scan.startup.specific-offsets", "10;20;30");
        options.put("scan.mount-retry-delay", "750 ms");
        options.put("scan.mount-retry-timeout", "500 ms");
        options.put("scan.async.worker-count", "2");
        options.put("scan.async.buffer-capacity", "4");
        options.put("scan.parallelism", "2");
        options.put("scan.trimmed-offset-policy", "SKIP");
        DynamicTableSource source = createSource(options);

        assertThat(source).isInstanceOf(YtQueueDynamicTableSource.class);
        for (DynamicTableSource current : List.of(source, source.copy())) {
            assertThat(runtimeProvider(current).createSource())
                    .extracting("startupMode", "specificOffsets", "trimmedOffsetPolicy",
                            "readerOptions.emptyPollBackoff",
                            "readerOptions.mountRetryDelay", "readerOptions.mountRetryTimeout",
                            "readerOptions.workerCount", "readerOptions.bufferCapacity")
                    .containsExactly(YtQueueStartupMode.SPECIFIC, List.of(10L, 20L, 30L),
                            YtQueueTrimmedOffsetPolicy.SKIP, Duration.ofMillis(250), Duration.ofMillis(750),
                            Duration.ofMillis(500), 2, 4);
        }
    }

    @Test
    void createsSourceWithUseTls() {
        Map<String, String> options = validSqlOptions();
        assertThat(createSource(options)).extracting("useTls").isEqualTo(false);

        options.put("use-tls", "true");
        assertThat(createSource(options)).extracting("useTls").isEqualTo(true);
    }

    @Test
    void createsSourceWithLatestStartupMode() {
        Map<String, String> options = validSqlOptions();
        options.put("scan.startup.mode", "LATEST");

        DynamicTableSource source = createSource(options);

        for (DynamicTableSource current : List.of(source, source.copy())) {
            assertThat(runtimeProvider(current).createSource()).extracting("startupMode")
                    .isEqualTo(YtQueueStartupMode.LATEST);
        }
    }

    @ParameterizedTest
    @CsvSource({"ROW, false", "ROW, true", "COLUMN, false", "COLUMN, true"})
    void passesConsumerPathAndTlsToRuntimeAndCopiedSource(String readMode, boolean useTls) {
        Map<String, String> options = validSqlOptions();
        options.put("consumer-path", "//home/test/consumer");
        options.put("scan.read-mode", readMode);
        options.put("use-tls", Boolean.toString(useTls));

        DynamicTableSource source = createSource(options);

        for (DynamicTableSource current : List.of(source, source.copy())) {
            assertThat(current).extracting("consumerPath", "useTls")
                    .containsExactly("//home/test/consumer", useTls);
            assertThat(runtimeProvider(current).createSource())
                    .isInstanceOf(YtQueueSource.class)
                    .extracting("consumerPath", "useTls")
                    .containsExactly("//home/test/consumer", useTls);
        }
    }

    @Test
    void rejectsStartupOptionsWithConsumerPath() {
        Map<String, String> startupModeOptions = validSqlOptions();
        startupModeOptions.put("consumer-path", "//home/test/consumer");
        startupModeOptions.put("scan.startup.mode", "EARLIEST");

        ValidationException startupModeFailure = assertThrows(
                ValidationException.class,
                () -> createSource(startupModeOptions));
        assertThat(startupModeFailure.getCause())
                .hasMessageContaining("must not be configured with 'consumer-path'");

        Map<String, String> specificOffsetOptions = validSqlOptions();
        specificOffsetOptions.put("consumer-path", "//home/test/consumer");
        specificOffsetOptions.put("scan.startup.specific-offsets", "10;20");

        ValidationException specificOffsetFailure = assertThrows(
                ValidationException.class,
                () -> createSource(specificOffsetOptions));
        assertThat(specificOffsetFailure.getCause())
                .hasMessageContaining("must not be configured with 'consumer-path'");
    }

    @Test
    void rejectsBlankConsumerPath() {
        Configuration options = Configuration.fromMap(validSqlOptions());
        options.set(CONSUMER_PATH, " ");

        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateRequiredOptions(options));
    }

    @Test
    void rejectsPropertiesFormatInsteadOfApplyingDifferentEffectiveOptions() {
        Map<String, String> options = Map.of(
                "connector", YTsaurusQueueDynamicTableFactory.IDENTIFIER,
                "proxy", "localhost:9013",
                "path", "//tmp/queue",
                "credentials-source", "options",
                "username", "user",
                "token", "token",
                "format", YsonFormatFactory.IDENTIFIER,
                "properties.format", "json");

        assertThrows(ValidationException.class, () -> createSource(options));
    }

    @Test
    void validatesStartupModeAndOffsetsTogether() {
        Configuration options = new Configuration();
        options.set(STARTUP_MODE, YtQueueStartupMode.SPECIFIC);
        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateScanOptions(options));

        options.set(SPECIFIC_OFFSETS, List.of(0L, 10L));
        YTsaurusQueueDynamicTableFactory.validateScanOptions(options);

        options.set(STARTUP_MODE, YtQueueStartupMode.LATEST);
        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateScanOptions(options));
    }

    @Test
    void rejectsEmptyAndNegativeSpecificOffsets() {
        Configuration options = new Configuration();
        options.set(STARTUP_MODE, YtQueueStartupMode.SPECIFIC);
        options.set(SPECIFIC_OFFSETS, List.of());

        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateScanOptions(options));

        options.set(SPECIFIC_OFFSETS, List.of(0L, -1L));
        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateScanOptions(options));
    }

    @ParameterizedTest(name = "{0}={1}")
    @CsvSource({
            "scan.max-row-count, 0",
            "scan.max-data-weight, 0 bytes",
            "scan.poll-backoff, 0 ms",
            "scan.mount-retry-delay, 0 ms",
            "scan.mount-retry-delay, 9223372037 s",
            "scan.mount-retry-timeout, 0 ms",
            "scan.mount-retry-timeout, 9223372037 s",
            "scan.async.worker-count, 0",
            "scan.async.buffer-capacity, 0"
    })
    void rejectsInvalidReaderOptionsFromSql(String option, String value) {
        Map<String, String> options = validSqlOptions();
        options.put(option, value);

        ValidationException failure = assertThrows(
                ValidationException.class,
                () -> createSource(options));

        assertThat(failure.getCause())
                .hasMessage("Invalid queue reader options")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsDiscoveryIntervalBelowSchedulerPrecision() {
        Configuration options = new Configuration();
        options.set(PARTITION_DISCOVERY_INTERVAL, Duration.ofNanos(1));

        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateScanOptions(options));
    }

    @Test
    void rejectsFormatsOtherThanYson() {
        Configuration options = new Configuration();
        options.set(FactoryUtil.FORMAT, "json");

        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateFormatIdentifier(options));
    }

    @Test
    void allowsAnyFormatInColumnReadMode() {
        Configuration options = new Configuration();
        options.set(FactoryUtil.FORMAT, "json");
        options.set(READ_MODE, YtQueueReadMode.COLUMN);

        YTsaurusQueueDynamicTableFactory.validateFormatIdentifier(options);
    }

    @Test
    void createsSourceInColumnReadModeWithoutCodecColumn() {
        Map<String, String> options = validSqlOptions();
        options.put("scan.read-mode", "COLUMN");

        DynamicTableSource source = createSource(options);

        assertThat(source).extracting("readMode").isEqualTo(YtQueueReadMode.COLUMN);
        assertThat(source).extracting("columnModeOptions.valueColumn").isEqualTo("value");
        assertThat(source).extracting("columnModeOptions.codecColumn").isNull();
        assertThat(source).extracting("columnModeOptions.ignoreDecompressionErrors").isEqualTo(false);
        assertRecordDeserializer(source, YtQueueColumnValueDeserializer.class);
        assertThat(runtimeProvider(source).createSource())
                .extracting("recordDeserializer.ignoreDecompressionErrors").isEqualTo(false);
    }

    @Test
    void createsSourceInColumnReadModeWithCustomColumns() {
        Map<String, String> options = validSqlOptions();
        options.put("scan.read-mode", "COLUMN");
        options.put("scan.value-column", "payload");
        options.put("scan.codec-column", "compression");

        DynamicTableSource source = createSource(options);

        assertThat(source).extracting("columnModeOptions.valueColumn").isEqualTo("payload");
        assertThat(source).extracting("columnModeOptions.codecColumn").isEqualTo("compression");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void passesDecompressionErrorOptionToRuntimeAndCopiedSource(boolean ignoreDecompressionErrors) {
        Map<String, String> options = validSqlOptions();
        options.put("scan.read-mode", "COLUMN");
        options.put("scan.codec-column", "codec");
        options.put("scan.ignore-decompression-errors", Boolean.toString(ignoreDecompressionErrors));

        DynamicTableSource source = createSource(options);

        for (DynamicTableSource current : List.of(source, source.copy())) {
            assertThat(current).extracting("columnModeOptions.ignoreDecompressionErrors")
                    .isEqualTo(ignoreDecompressionErrors);
            assertThat(runtimeProvider(current).createSource())
                    .extracting("recordDeserializer.ignoreDecompressionErrors")
                    .isEqualTo(ignoreDecompressionErrors);
        }
    }

    @Test
    void usesRowReadModeByDefault() {
        DynamicTableSource source = createSource(validSqlOptions());

        assertThat(source).extracting("readMode").isEqualTo(YtQueueReadMode.ROW);
        assertThat(source).extracting("columnModeOptions").isNull();
        assertThat(source).extracting("readerOptions.mountRetryDelay").isEqualTo(Duration.ofSeconds(1));
        assertThat(source).extracting("readerOptions.mountRetryTimeout").isEqualTo(Duration.ofMinutes(5));
        assertRecordDeserializer(source, YtQueueRowDataDeserializer.class);
    }

    @Test
    void rejectsColumnOptionsInRowReadMode() {
        Map<String, String> valueColumnOptions = validSqlOptions();
        valueColumnOptions.put("scan.value-column", "payload");
        assertThrows(ValidationException.class, () -> createSource(valueColumnOptions));

        Map<String, String> codecColumnOptions = validSqlOptions();
        codecColumnOptions.put("scan.codec-column", "codec");
        assertThrows(ValidationException.class, () -> createSource(codecColumnOptions));
    }

    @Test
    void rejectsEnabledDecompressionErrorSkippingInRowReadMode() {
        Map<String, String> options = validSqlOptions();
        options.put("scan.ignore-decompression-errors", "true");

        assertThrows(ValidationException.class, () -> createSource(options));
    }

    @Test
    void rejectsBlankAndEqualColumnNames() {
        Configuration options = new Configuration();
        options.set(READ_MODE, YtQueueReadMode.COLUMN);
        options.set(VALUE_COLUMN, " ");

        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.createColumnModeOptions(options));

        options.set(VALUE_COLUMN, "payload");
        options.set(CODEC_COLUMN, "payload");
        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.createColumnModeOptions(options));
    }

    @Test
    void requiresExplicitCredentialsForOptionsProvider() {
        Configuration options = new Configuration();
        options.set(CREDENTIALS_SOURCE, "options");

        assertThrows(
                ValidationException.class,
                () -> new YTsaurusQueueDynamicTableFactory().validateCredentialsOptions(options));
    }

    @Test
    void rejectsBlankRequiredValuesAndNonPositiveParallelism() {
        Configuration options = new Configuration();
        options.setString("proxy", "localhost:9013");
        options.setString("path", " ");
        options.setString("credentials-source", "env");

        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateRequiredOptions(options));

        options.setString("path", "//tmp/queue");
        options.set(FactoryUtil.SOURCE_PARALLELISM, 0);
        assertThrows(
                ValidationException.class,
                () -> YTsaurusQueueDynamicTableFactory.validateRequiredOptions(options));
    }

    private static DynamicTableSource createSource(Map<String, String> options) {
        Schema schema = Schema.newBuilder().column("payload", DataTypes.STRING()).build();
        CatalogTable catalogTable = CatalogTable.newBuilder()
                .schema(schema)
                .options(options)
                .build();
        ResolvedCatalogTable resolvedTable = new ResolvedCatalogTable(
                catalogTable,
                ResolvedSchema.of(Column.physical("payload", DataTypes.STRING())));
        return FactoryUtil.createDynamicTableSource(
                null,
                ObjectIdentifier.of("catalog", "database", "queue"),
                resolvedTable,
                Map.of(),
                new Configuration(),
                YTsaurusQueueDynamicTableFactoryTest.class.getClassLoader(),
                false);
    }

    private static void assertRecordDeserializer(
            DynamicTableSource tableSource,
            Class<?> expectedDeserializerClass) {
        assertThat(runtimeProvider(tableSource).createSource())
                .extracting("recordDeserializer")
                .isInstanceOf(expectedDeserializerClass);
    }

    private static SourceProvider runtimeProvider(DynamicTableSource tableSource) {
        ScanTableSource.ScanContext context = mock(ScanTableSource.ScanContext.class);
        doReturn(TypeInformation.of(RowData.class))
                .when(context)
                .createTypeInformation(any(DataType.class));

        return (SourceProvider) ((ScanTableSource) tableSource)
                .getScanRuntimeProvider(context);
    }

    private static Map<String, String> validSqlOptions() {
        return new HashMap<>(Map.of(
                "connector", YTsaurusQueueDynamicTableFactory.IDENTIFIER,
                "proxy", "localhost:9013",
                "path", "//tmp/queue",
                "credentials-source", "options",
                "username", "user",
                "token", "token",
                "format", YsonFormatFactory.IDENTIFIER));
    }
}
