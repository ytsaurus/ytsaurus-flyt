package tech.ytsaurus.flyt.connectors.ytsaurus.producer.queue;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.ToIntFunction;

import javax.annotation.Nullable;

import lombok.Getter;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;

/**
 * Routes rows with equal key fields to the same queue tablet, like the Kafka producer does for keyed records.
 *
 * <p>The tablet is {@code (murmur2(key) & 0x7fffffff) % tablet_count}, where {@code key} is the UTF-8 encoding of
 * the key field values joined with {@code '|'}, a null value is {@code "null"}, and {@code murmur2} is 32-bit
 * MurmurHash2.
 */
@Getter
public final class YtQueueHashPartitioner implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final char DELIMITER = '|';

    private final List<String> keyFields;
    @Nullable
    private final Integer bucketCount;

    /**
     * @param keyFields   fields whose values select the tablet
     * @param bucketCount expected queue tablet count; {@code null} accepts the current tablet count
     */
    public YtQueueHashPartitioner(List<String> keyFields, @Nullable Integer bucketCount) {
        Objects.requireNonNull(keyFields, "Key fields must not be null");
        if (keyFields.isEmpty()) {
            throw new IllegalArgumentException("Hash partitioning requires at least one key field");
        }
        if (new HashSet<>(keyFields).size() != keyFields.size()) {
            throw new IllegalArgumentException("Hash partitioning key fields must be distinct: " + keyFields);
        }
        if (bucketCount != null && bucketCount <= 0) {
            throw new IllegalArgumentException("Bucket count must be greater than zero");
        }
        this.keyFields = List.copyOf(keyFields);
        this.bucketCount = bucketCount;
    }

    public static YtQueueHashPartitioner of(String... keyFields) {
        return new YtQueueHashPartitioner(List.of(keyFields), null);
    }

    /** Checks that the key fields exist in {@code rowType} and have supported types. */
    public void validate(RowType rowType) {
        for (String field : keyFields) {
            int index = rowType.getFieldIndex(field);
            if (index < 0) {
                throw new IllegalArgumentException("Hash partitioning key field '" + field + "' is not in the schema");
            }
            LogicalType type = rowType.getTypeAt(index);
            if (!LogicalTypeChecks.hasWellDefinedString(type) || type.is(LogicalTypeFamily.APPROXIMATE_NUMERIC)) {
                throw new IllegalArgumentException("Hash partitioning key field '" + field + "' has unsupported type " +
                        type + "; use integer, boolean or character string types");
            }
        }
    }

    ToIntFunction<RowData> createRouter(RowType rowType, long tabletCount) {
        validate(rowType);
        if (bucketCount != null && bucketCount != tabletCount) {
            throw new IllegalArgumentException("Declared bucket count " + bucketCount +
                    " does not match queue tablet count " + tabletCount);
        }
        if (tabletCount <= 0 || tabletCount > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Unsupported queue tablet count " + tabletCount);
        }
        RowData.FieldGetter[] getters = keyFields.stream()
                .map(field -> {
                    int index = rowType.getFieldIndex(field);
                    return RowData.createFieldGetter(rowType.getTypeAt(index), index);
                })
                .toArray(RowData.FieldGetter[]::new);
        int tablets = (int) tabletCount;
        return row -> {
            StringBuilder key = new StringBuilder();
            for (int i = 0; i < getters.length; i++) {
                if (i > 0) {
                    key.append(DELIMITER);
                }
                key.append(getters[i].getFieldOrNull(row));
            }
            return tabletIndex(key.toString().getBytes(StandardCharsets.UTF_8), tablets);
        };
    }

    static int tabletIndex(byte[] key, int tabletCount) {
        return (murmur2(key) & 0x7fffffff) % tabletCount;
    }

    /** 32-bit MurmurHash2 with seed {@code 0x9747b28c}, as in commons-codec {@code MurmurHash2.hash32(byte[], int)}. */
    static int murmur2(byte[] data) {
        int length = data.length;
        int m = 0x5bd1e995;
        int r = 24;
        int h = 0x9747b28c ^ length;
        int length4 = length / 4;
        for (int i = 0; i < length4; i++) {
            int i4 = i * 4;
            int k = (data[i4] & 0xff) + ((data[i4 + 1] & 0xff) << 8) + ((data[i4 + 2] & 0xff) << 16) +
                    ((data[i4 + 3] & 0xff) << 24);
            k *= m;
            k ^= k >>> r;
            k *= m;
            h *= m;
            h ^= k;
        }
        int tail = length & ~3;
        switch (length % 4) {
            case 3:
                h ^= (data[tail + 2] & 0xff) << 16;
                // fall through
            case 2:
                h ^= (data[tail + 1] & 0xff) << 8;
                // fall through
            case 1:
                h ^= data[tail] & 0xff;
                h *= m;
                break;
            default:
                break;
        }
        h ^= h >>> 13;
        h *= m;
        h ^= h >>> 15;
        return h;
    }
}
