package tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.initializer;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import javax.annotation.Nullable;

import tech.ytsaurus.client.ApiServiceClient;
import tech.ytsaurus.client.request.ListQueueConsumerRegistrations;
import tech.ytsaurus.client.request.ListQueueConsumerRegistrationsResult.QueueConsumerRegistration;
import tech.ytsaurus.client.request.LookupRowsRequest;
import tech.ytsaurus.core.cypress.YPath;
import tech.ytsaurus.core.tables.ColumnValueType;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.ysontree.YTreeMapNode;
import tech.ytsaurus.ysontree.YTreeNode;

import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.config.YtQueueStartupMode;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.queue.source.enumerator.metadata.YtQueueMetadata;

public final class YTsaurusQueueConsumerOffsetInitializer implements YtQueueOffsetInitializer {
    private static final String QUEUE_CLUSTER_COLUMN = "queue_cluster";
    private static final String QUEUE_PATH_COLUMN = "queue_path";
    private static final String PARTITION_INDEX_COLUMN = "partition_index";
    private static final String OFFSET_COLUMN = "offset";
    private static final String CLUSTER_ATTRIBUTE = "cluster";

    private static final TableSchema KEY_SCHEMA = TableSchema.builder()
            .addKey(QUEUE_CLUSTER_COLUMN, ColumnValueType.STRING)
            .addKey(QUEUE_PATH_COLUMN, ColumnValueType.STRING)
            .addKey(PARTITION_INDEX_COLUMN, ColumnValueType.UINT64)
            .build()
            .toLookup();

    private final ApiServiceClient client;

    private final YPath consumerPath;

    private final YPath queuePath;

    @Nullable
    private YTreeNode registeredQueuePath;

    /** Uses a shared client whose lifecycle is managed by the caller. */
    public YTsaurusQueueConsumerOffsetInitializer(
            ApiServiceClient client,
            String consumerPath,
            String queuePath) {
        this.client = Objects.requireNonNull(client, "YT client must not be null");
        this.consumerPath = YPath.simple(Objects.requireNonNull(consumerPath, "Consumer path must not be null"));
        this.queuePath = YPath.simple(Objects.requireNonNull(queuePath, "Queue path must not be null"));
    }

    @Override
    public Map<Integer, Long> getInitialOffsets(
            YtQueueMetadata metadata,
            List<Integer> partitionIndexes) {
        Objects.requireNonNull(metadata, "Queue metadata must not be null");
        Objects.requireNonNull(partitionIndexes, "Queue partition indexes must not be null");
        for (int partitionIndex : partitionIndexes) {
            if (partitionIndex < 0 || partitionIndex >= metadata.getPartitionCount()) {
                throw new IllegalArgumentException(
                        "partitionIndex must be between zero and the queue partition count");
            }
        }
        if (partitionIndexes.isEmpty()) {
            return Map.of();
        }

        YTreeNode registeredPath = getRegisteredQueuePath();
        String queueCluster = registeredPath.getAttributeOrThrow(CLUSTER_ATTRIBUTE).stringValue();
        String queueTablePath = registeredPath.stringValue();

        // PullConsumer can return the first available offset instead of the stored, trimmed offset.
        LookupRowsRequest.Builder request = LookupRowsRequest.builder()
                .setPath(consumerPath.toString())
                .setSchema(KEY_SCHEMA)
                .addLookupColumn(OFFSET_COLUMN)
                // Keep missing rows as null slots so results remain aligned with partitionIndexes.
                .setKeepMissingRows(true);
        for (int partitionIndex : partitionIndexes) {
            request.addFilter(queueCluster, queueTablePath, (long) partitionIndex);
        }
        List<YTreeMapNode> rows = client.lookupRows(request.build()).join().getYTreeRows();
        if (rows.size() != partitionIndexes.size()) {
            throw new IllegalStateException(
                    "Expected " + partitionIndexes.size() +
                            " consumer offset rows, got " + rows.size());
        }

        Map<Integer, Long> offsets = new LinkedHashMap<>(partitionIndexes.size());
        List<Integer> missingPartitions = new ArrayList<>();
        for (int index = 0; index < partitionIndexes.size(); index++) {
            int partitionIndex = partitionIndexes.get(index);
            YTreeMapNode row = rows.get(index);
            if (row == null) {
                missingPartitions.add(partitionIndex);
                continue;
            }
            long offset = row.getLong(OFFSET_COLUMN);
            if (offset < 0) {
                throw new IllegalStateException(
                        "Consumer offset must be nonnegative for partition " + partitionIndex);
            }
            offsets.put(partitionIndex, offset);
        }
        offsets.putAll(YTsaurusQueueOffsetInitializer.readTabletOffsets(
                client, queuePath, missingPartitions, YtQueueStartupMode.EARLIEST));
        return offsets;
    }

    private YTreeNode getRegisteredQueuePath() {
        if (registeredQueuePath == null) {
            ListQueueConsumerRegistrations request = ListQueueConsumerRegistrations.builder()
                    .setQueuePath(queuePath)
                    .setConsumerPath(consumerPath)
                    .build();
            List<QueueConsumerRegistration> registrations =
                    client.listQueueConsumerRegistrations(request).join().getQueueConsumerRegistrations();
            if (registrations.size() != 1) {
                throw new IllegalStateException(
                        "Expected one registration for queue " + queuePath + " and consumer " + consumerPath +
                                ", got " + registrations.size());
            }
            registeredQueuePath = registrations.get(0).getQueuePath().toTree();
        }
        return registeredQueuePath;
    }
}
