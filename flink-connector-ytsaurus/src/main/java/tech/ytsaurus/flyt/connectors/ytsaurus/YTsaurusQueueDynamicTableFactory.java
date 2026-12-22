package tech.ytsaurus.flyt.connectors.ytsaurus;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import javax.annotation.Nullable;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.TableDistribution;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DeserializationFormatFactory;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.factories.SerializationFormatFactory;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimeType;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.CredentialsProvider;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueColumnModeOptions;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueReadMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueStartupMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.YtQueueReaderOptions;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.table.YtQueueDynamicTableSource;
import tech.ytsaurus.flyt.connectors.ytsaurus.producer.queue.YtQueueDynamicTableSink;
import tech.ytsaurus.flyt.connectors.ytsaurus.producer.queue.YtQueueHashPartitioner;
import tech.ytsaurus.flyt.connectors.ytsaurus.producer.queue.YtQueueWriteMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.producer.queue.YtQueueWriterOptions;
import tech.ytsaurus.flyt.connectors.ytsaurus.utils.YtConfigUtils;

import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.COMMIT_TRANSACTION_PERIOD;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.CREDENTIALS_SOURCE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.FLUSH_MODIFICATION_PERIOD;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PATH;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PRESERVE_WRITE_ORDER;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PROXY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.RETRY_STRATEGY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.ROWS_IN_MODIFICATION_LIMIT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.ROWS_IN_TRANSACTION_LIMIT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.TRANSACTION_TIMEOUT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.USE_TLS;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YT_TOKEN_OPTION;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YT_USERNAME_OPTION;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.ASYNC_BUFFER_CAPACITY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.ASYNC_WORKER_COUNT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.CODEC_COLUMN;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.CONSUMER_PATH;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.IGNORE_DECOMPRESSION_ERRORS;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MAX_DATA_WEIGHT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MAX_ROW_COUNT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MOUNT_RETRY_DELAY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.MOUNT_RETRY_TIMEOUT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.PARTITION_DISCOVERY_INTERVAL;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.POLL_BACKOFF;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.READ_MODE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.SINK_VALUE_COLUMN;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.SPECIFIC_OFFSETS;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.STARTUP_MODE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.TRIMMED_OFFSET_POLICY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.VALUE_COLUMN;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtQueueConnectorOptions.WRITE_MODE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.table.YtQueueColumnValueDeserializer.DEFAULT_VALUE_COLUMN;
import static tech.ytsaurus.flyt.connectors.ytsaurus.producer.YtWriterOptions.DEFAULT_COMMIT_TRANSACTION_PERIOD;
import static tech.ytsaurus.flyt.connectors.ytsaurus.producer.YtWriterOptions.DEFAULT_FLUSH_MODIFICATION_PERIOD;
import static tech.ytsaurus.flyt.connectors.ytsaurus.producer.YtWriterOptions.DEFAULT_ROWS_IN_MODIFICATION_LIMIT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.producer.YtWriterOptions.DEFAULT_ROWS_IN_TRANSACTION_LIMIT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.producer.YtWriterOptions.DEFAULT_TRANSACTION_TIMEOUT;
import static tech.ytsaurus.flyt.connectors.ytsaurus.utils.RetryUtils.getRetryStrategy;

public class YTsaurusQueueDynamicTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {
    public static final String IDENTIFIER = "ytsaurus-queue";
    static final String SUPPORTED_FORMAT = "yson";
    private static final Set<ConfigOption<?>> REQUIRED_OPTIONS =
            Set.of(PROXY, PATH, FactoryUtil.FORMAT);
    private static final Set<ConfigOption<?>> OPTIONAL_OPTIONS = Set.of(
            CREDENTIALS_SOURCE,
            YT_USERNAME_OPTION,
            YT_TOKEN_OPTION,
            USE_TLS,
            CONSUMER_PATH,
            STARTUP_MODE,
            SPECIFIC_OFFSETS,
            TRIMMED_OFFSET_POLICY,
            MAX_ROW_COUNT,
            MAX_DATA_WEIGHT,
            POLL_BACKOFF,
            MOUNT_RETRY_DELAY,
            MOUNT_RETRY_TIMEOUT,
            ASYNC_WORKER_COUNT,
            ASYNC_BUFFER_CAPACITY,
            PARTITION_DISCOVERY_INTERVAL,
            READ_MODE,
            VALUE_COLUMN,
            CODEC_COLUMN,
            IGNORE_DECOMPRESSION_ERRORS,
            WRITE_MODE,
            SINK_VALUE_COLUMN,
            ROWS_IN_MODIFICATION_LIMIT,
            ROWS_IN_TRANSACTION_LIMIT,
            FLUSH_MODIFICATION_PERIOD,
            COMMIT_TRANSACTION_PERIOD,
            TRANSACTION_TIMEOUT,
            PRESERVE_WRITE_ORDER,
            RETRY_STRATEGY,
            FactoryUtil.SINK_PARALLELISM,
            FactoryUtil.SOURCE_PARALLELISM);

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        ReadableConfig options = helper.getOptions();
        validateSinkFormatIdentifier(options);
        EncodingFormat<SerializationSchema<RowData>> encodingFormat =
                helper.discoverEncodingFormat(SerializationFormatFactory.class, FactoryUtil.FORMAT);
        helper.validate();
        validateRequiredOptions(options);
        validateCredentialsOptions(options);
        if (!ChangelogMode.insertOnly().equals(encodingFormat.getChangelogMode())) {
            throw new ValidationException("The encoder for 'ytsaurus-queue' must be insert-only");
        }
        if (context.getCatalogTable().getResolvedSchema().getPrimaryKey().isPresent()) {
            throw new ValidationException("The 'ytsaurus-queue' sink does not support PRIMARY KEY constraints");
        }
        if (SUPPORTED_FORMAT.equals(options.get(FactoryUtil.FORMAT))) {
            validateYsonSinkType(context.getPhysicalRowDataType().getLogicalType());
        }
        YtQueueHashPartitioner partitioner = createPartitioner(
                context.getCatalogTable().getDistribution(),
                (RowType) context.getPhysicalRowDataType().getLogicalType());
        return YtQueueDynamicTableSink.builder()
                .proxy(options.get(PROXY))
                .queuePath(options.get(PATH))
                .credentialsProvider(getAndValidateCredentialsProvider(options))
                .encodingFormat(encodingFormat)
                .physicalRowDataType(context.getPhysicalRowDataType())
                .writeMode(options.get(WRITE_MODE))
                .valueColumn(options.getOptional(SINK_VALUE_COLUMN).orElse(DEFAULT_VALUE_COLUMN))
                .writerOptions(createWriterOptions(options, partitioner))
                .retryStrategy(getRetryStrategy(options))
                .parallelism(options.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(null))
                .useTls(options.get(USE_TLS))
                .build();
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        ReadableConfig options = helper.getOptions();
        validateFormatIdentifier(options);
        DecodingFormat<DeserializationSchema<RowData>> decodingFormat =
                helper.discoverDecodingFormat(DeserializationFormatFactory.class, FactoryUtil.FORMAT);

        helper.validate();
        validateChangelogMode(decodingFormat);
        validateRequiredOptions(options);
        validateConsumerOptions(options);
        validateScanOptions(options);
        validateCredentialsOptions(options);
        CredentialsProvider credentialsProvider = getAndValidateCredentialsProvider(options);
        YtQueueReaderOptions readerOptions = createReaderOptions(options);
        YtQueueColumnModeOptions columnModeOptions = createColumnModeOptions(options);

        return YtQueueDynamicTableSource.builder()
                .proxy(options.get(PROXY))
                .queuePath(options.get(PATH))
                .consumerPath(options.getOptional(CONSUMER_PATH).orElse(null))
                .credentialsProvider(credentialsProvider)
                .decodingFormat(decodingFormat)
                .physicalRowDataType(context.getPhysicalRowDataType())
                .startupMode(options.get(STARTUP_MODE))
                .specificOffsets(options.getOptional(SPECIFIC_OFFSETS).orElse(null))
                .trimmedOffsetPolicy(options.get(TRIMMED_OFFSET_POLICY))
                .readerOptions(readerOptions)
                .readMode(options.get(READ_MODE))
                .columnModeOptions(columnModeOptions)
                .partitionDiscoveryInterval(options.get(PARTITION_DISCOVERY_INTERVAL))
                .parallelism(options.getOptional(FactoryUtil.SOURCE_PARALLELISM).orElse(null))
                .useTls(options.get(USE_TLS))
                .build();
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return REQUIRED_OPTIONS;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return OPTIONAL_OPTIONS;
    }

    static void validateSinkFormatIdentifier(ReadableConfig options) {
        if (options.get(WRITE_MODE) == YtQueueWriteMode.ROW &&
                !SUPPORTED_FORMAT.equals(options.get(FactoryUtil.FORMAT))) {
            throw new ValidationException(
                    "The 'ytsaurus-queue' sink supports only 'format' = 'yson' for " +
                            "'sink.write-mode' = 'ROW'; use 'COLUMN' to write a serialized payload");
        }
    }

    private static void validateYsonSinkType(LogicalType type) {
        switch (type.getTypeRoot()) {
            case DECIMAL:
                throw new ValidationException(
                        "The YSON encoder cannot write DECIMAL values without loss; " +
                                "use 'sink.write-mode' = 'COLUMN' with a format such as 'json'");
            case TIME_WITHOUT_TIME_ZONE:
                if (((TimeType) type).getPrecision() > 0) {
                    throw new ValidationException(
                            "The YSON encoder cannot preserve fractional seconds in TIME values; " +
                                    "use TIME(0) if whole seconds are sufficient, " +
                                    "or represent the value as STRING with the required precision");
                }
                break;
            default:
                break;
        }
        type.getChildren().forEach(YTsaurusQueueDynamicTableFactory::validateYsonSinkType);
    }

    @Nullable
    static YtQueueHashPartitioner createPartitioner(Optional<TableDistribution> distribution, RowType rowType) {
        if (distribution.isEmpty()) {
            return null;
        }
        TableDistribution value = distribution.get();
        if (!YtQueueDynamicTableSink.SUPPORTED_ALGORITHMS.contains(value.getKind())) {
            throw new ValidationException(
                    "The 'ytsaurus-queue' sink supports only DISTRIBUTED BY HASH(...) or DISTRIBUTED BY (...)");
        }
        if (value.getBucketCount().isPresent()) {
            throw new ValidationException("The 'ytsaurus-queue' sink does not support INTO n BUCKETS; " +
                    "the bucket count is the queue tablet count");
        }
        try {
            YtQueueHashPartitioner partitioner = new YtQueueHashPartitioner(value.getBucketKeys());
            partitioner.validate(rowType);
            return partitioner;
        } catch (IllegalArgumentException e) {
            throw new ValidationException("Invalid DISTRIBUTED BY clause for 'ytsaurus-queue'", e);
        }
    }

    static YtQueueWriterOptions createWriterOptions(
            ReadableConfig options, @Nullable YtQueueHashPartitioner partitioner) {
        options.getOptional(FactoryUtil.SINK_PARALLELISM).ifPresent(parallelism -> {
            if (parallelism <= 0) {
                throw new ValidationException("'sink.parallelism' must be greater than zero");
            }
        });
        options.getOptional(SINK_VALUE_COLUMN).ifPresent(column -> {
            if (options.get(WRITE_MODE) != YtQueueWriteMode.COLUMN) {
                throw new ValidationException("'sink.value-column' requires 'sink.write-mode' = 'COLUMN'");
            }
            validateNonBlank(column, SINK_VALUE_COLUMN.key());
            if (column.startsWith("$")) {
                throw new ValidationException("'sink.value-column' must not be a system column");
            }
        });
        try {
            return new YtQueueWriterOptions(
                    options.getOptional(ROWS_IN_MODIFICATION_LIMIT).orElse(DEFAULT_ROWS_IN_MODIFICATION_LIMIT),
                    options.getOptional(ROWS_IN_TRANSACTION_LIMIT).orElse(DEFAULT_ROWS_IN_TRANSACTION_LIMIT),
                    options.getOptional(FLUSH_MODIFICATION_PERIOD).orElse(DEFAULT_FLUSH_MODIFICATION_PERIOD),
                    options.getOptional(COMMIT_TRANSACTION_PERIOD).orElse(DEFAULT_COMMIT_TRANSACTION_PERIOD),
                    options.getOptional(TRANSACTION_TIMEOUT).orElse(DEFAULT_TRANSACTION_TIMEOUT),
                    partitioner,
                    options.get(PRESERVE_WRITE_ORDER));
        } catch (IllegalArgumentException e) {
            throw new ValidationException("Invalid queue writer options", e);
        }
    }

    static void validateRequiredOptions(ReadableConfig options) {
        validateNonBlank(options.get(PROXY), "proxy");
        validateNonBlank(options.get(PATH), "path");
        options.getOptional(CREDENTIALS_SOURCE)
                .ifPresent(credentialsSource -> validateNonBlank(credentialsSource, "credentials-source"));
        options.getOptional(CONSUMER_PATH)
                .ifPresent(consumerPath -> validateNonBlank(consumerPath, "consumer-path"));
        options.getOptional(FactoryUtil.SOURCE_PARALLELISM).ifPresent(parallelism -> {
            if (parallelism <= 0) {
                throw new ValidationException("'scan.parallelism' must be greater than zero");
            }
        });
    }

    static void validateConsumerOptions(ReadableConfig options) {
        if (options.getOptional(CONSUMER_PATH).isEmpty()) {
            return;
        }
        if (options.getOptional(STARTUP_MODE).isPresent()
                || options.getOptional(SPECIFIC_OFFSETS).isPresent()) {
            throw new ValidationException(
                    "'scan.startup.mode' and 'scan.startup.specific-offsets' " +
                            "must not be configured with 'consumer-path'");
        }
    }

    static void validateScanOptions(ReadableConfig options) {
        validateSpecificOffsets(
                options.get(STARTUP_MODE),
                options.getOptional(SPECIFIC_OFFSETS).orElse(null));

        validatePositiveMilliseconds(
                options.get(PARTITION_DISCOVERY_INTERVAL),
                "scan.partition-discovery.interval");
    }

    private static void validateSpecificOffsets(
            YtQueueStartupMode startupMode,
            @Nullable List<Long> specificOffsets) {
        if (startupMode == YtQueueStartupMode.SPECIFIC) {
            if (specificOffsets == null || specificOffsets.isEmpty()) {
                throw new ValidationException(
                        "'scan.startup.specific-offsets' must contain at least one offset " +
                                "for SPECIFIC startup mode");
            }
            for (int index = 0; index < specificOffsets.size(); index++) {
                Long offset = specificOffsets.get(index);
                if (offset == null || offset < 0) {
                    throw new ValidationException(
                            "'scan.startup.specific-offsets' offset at index " + index +
                                    " must be nonnegative");
                }
            }
        } else if (specificOffsets != null) {
            throw new ValidationException(
                    "'scan.startup.specific-offsets' is only valid for SPECIFIC startup mode");
        }
    }

    static YtQueueReaderOptions createReaderOptions(ReadableConfig options) {
        try {
            return new YtQueueReaderOptions(
                    options.get(MAX_ROW_COUNT),
                    options.get(MAX_DATA_WEIGHT).getBytes(),
                    options.get(POLL_BACKOFF),
                    options.get(MOUNT_RETRY_DELAY),
                    options.get(MOUNT_RETRY_TIMEOUT),
                    options.get(ASYNC_WORKER_COUNT),
                    options.get(ASYNC_BUFFER_CAPACITY));
        } catch (IllegalArgumentException e) {
            throw new ValidationException("Invalid queue reader options", e);
        }
    }

    @Nullable
    static YtQueueColumnModeOptions createColumnModeOptions(ReadableConfig options) {
        if (options.get(READ_MODE) != YtQueueReadMode.COLUMN) {
            if (options.getOptional(VALUE_COLUMN).isPresent() || options.getOptional(CODEC_COLUMN).isPresent() ||
                    options.get(IGNORE_DECOMPRESSION_ERRORS)) {
                throw new ValidationException(
                        "'scan.value-column', 'scan.codec-column' and 'scan.ignore-decompression-errors' " +
                                "are only valid " +
                                "for 'scan.read-mode' = 'COLUMN'");
            }
            return null;
        }
        String valueColumn = options.getOptional(VALUE_COLUMN).orElse(DEFAULT_VALUE_COLUMN);
        try {
            return new YtQueueColumnModeOptions(
                    valueColumn,
                    options.getOptional(CODEC_COLUMN).orElse(null),
                    options.get(IGNORE_DECOMPRESSION_ERRORS));
        } catch (IllegalArgumentException | NullPointerException e) {
            throw new ValidationException("Invalid queue column mode options", e);
        }
    }

    static void validateFormatIdentifier(ReadableConfig options) {
        if (options.get(READ_MODE) == YtQueueReadMode.COLUMN) {
            return;
        }
        String format = options.get(FactoryUtil.FORMAT);
        if (!SUPPORTED_FORMAT.equals(format)) {
            throw new ValidationException(
                    "The 'ytsaurus-queue' connector supports only 'format' = 'yson' for " +
                            "'scan.read-mode' = 'ROW'; in 'COLUMN' mode the column payload is passed " +
                            "to the configured format as is");
        }
    }

    static void validateChangelogMode(DecodingFormat<?> decodingFormat) {
        if (!ChangelogMode.insertOnly().equals(decodingFormat.getChangelogMode())) {
            throw new ValidationException("The decoder for 'ytsaurus-queue' must be insert-only");
        }
    }

    protected void validateCredentialsOptions(ReadableConfig options) {
        if (options.getOptional(CREDENTIALS_SOURCE).isEmpty() ||
                !"options".equalsIgnoreCase(options.get(CREDENTIALS_SOURCE))) {
            return;
        }
        String username = options.getOptional(YT_USERNAME_OPTION).orElse(null);
        String token = options.getOptional(YT_TOKEN_OPTION).orElse(null);
        if (username == null || username.isBlank() || token == null || token.isBlank()) {
            throw new ValidationException(
                    "Non-blank 'username' and 'token' are required for 'credentials-source' = 'options'");
        }
    }

    protected CredentialsProvider getAndValidateCredentialsProvider(ReadableConfig options) {
        return YtConfigUtils.getAndValidateCredentialsProvider(options);
    }

    private static void validateNonBlank(String value, String key) {
        if (value.isBlank()) {
            throw new ValidationException("'" + key + "' must not be blank");
        }
    }

    private static void validatePositiveMilliseconds(Duration value, String key) {
        if (value.isZero() || value.isNegative()) {
            throw new ValidationException("'" + key + "' must be greater than zero");
        }
        try {
            if (value.toMillis() == 0) {
                throw new ValidationException("'" + key + "' must be at least one millisecond");
            }
        } catch (ArithmeticException e) {
            throw new ValidationException("'" + key + "' is too large", e);
        }
    }
}
