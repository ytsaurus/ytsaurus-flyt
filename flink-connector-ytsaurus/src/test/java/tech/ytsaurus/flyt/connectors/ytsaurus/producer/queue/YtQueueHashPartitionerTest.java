package tech.ytsaurus.flyt.connectors.ytsaurus.producer.queue;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.ToIntFunction;

import org.apache.commons.codec.digest.MurmurHash2;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class YtQueueHashPartitionerTest {
    private static final RowType ROW_TYPE = (RowType) DataTypes.ROW(
            DataTypes.FIELD("tenant_id", DataTypes.BIGINT()),
            DataTypes.FIELD("order_id", DataTypes.STRING()),
            DataTypes.FIELD("payload", DataTypes.STRING()),
            DataTypes.FIELD("small_tenant_id", DataTypes.INT()),
            DataTypes.FIELD("amount", DataTypes.DOUBLE()),
            DataTypes.FIELD("raw", DataTypes.BYTES())).getLogicalType();
    private static final YtQueueHashPartitioner BY_ORDER = YtQueueHashPartitioner.of("tenant_id", "order_id");

    @ParameterizedTest
    @CsvSource({
            "'', 275646681",
            "a, -1563381124",
            "ab, 316155434",
            "abc, 479470107",
            "21, -973932308",
            "foobar, -790332482",
            "a-little-bit-long-string, -985981536"
    })
    void murmur2MatchesKnownValues(String input, int expected) {
        assertThat(YtQueueHashPartitioner.murmur2(input.getBytes(StandardCharsets.UTF_8))).isEqualTo(expected);
    }

    @Test
    void murmur2MatchesCommonsCodec() {
        Random random = new Random(42);
        for (int i = 0; i < 10_000; i++) {
            byte[] data = new byte[random.nextInt(64)];
            random.nextBytes(data);
            assertThat(YtQueueHashPartitioner.murmur2(data)).isEqualTo(MurmurHash2.hash32(data, data.length));
        }
    }

    @Test
    void routesJoinedKey() {
        // Expected values come from commons-codec MurmurHash2 over the UTF-8 keys "7|order-42", "7|null", "7|заказ-42".
        assertThat(BY_ORDER.createRouter(ROW_TYPE, 5).applyAsInt(row(7L, "order-42", "created"))).isEqualTo(4);
        assertThat(BY_ORDER.createRouter(ROW_TYPE, 8).applyAsInt(row(7L, "order-42", "created"))).isEqualTo(6);
        assertThat(BY_ORDER.createRouter(ROW_TYPE, 5).applyAsInt(row(7L, null, "created"))).isEqualTo(1);
        assertThat(BY_ORDER.createRouter(ROW_TYPE, 8).applyAsInt(row(7L, "заказ-42", "created"))).isEqualTo(3);
    }

    @Test
    void sameKeyUsesSameTabletRegardlessOfOtherFieldsAndIntegerWidth() {
        ToIntFunction<RowData> router = BY_ORDER.createRouter(ROW_TYPE, 8);
        int created = router.applyAsInt(row(7L, "order-42", "created"));

        assertThat(router.applyAsInt(row(7L, "order-42", "paid"))).isEqualTo(created);
        ToIntFunction<RowData> intRouter =
                new YtQueueHashPartitioner(List.of("small_tenant_id", "order_id"), null).createRouter(ROW_TYPE, 8);
        GenericRowData intKey = row(0L, "order-42", "created");
        intKey.setField(3, 7);
        assertThat(intRouter.applyAsInt(intKey)).isEqualTo(created);
    }

    @Test
    void spreadsKeysOverAllTablets() {
        ToIntFunction<RowData> router = BY_ORDER.createRouter(ROW_TYPE, 8);
        Set<Integer> tablets = new HashSet<>();
        for (int order = 0; order < 200; order++) {
            tablets.add(router.applyAsInt(row(1L, "order-" + order, "created")));
        }
        assertThat(tablets).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5, 6, 7);
    }

    @Test
    void acceptsMatchingBucketCountAndSurvivesSerialization() throws Exception {
        YtQueueHashPartitioner restored = InstantiationUtil.clone(
                new YtQueueHashPartitioner(List.of("tenant_id", "order_id"), 8), getClass().getClassLoader());

        assertThat(restored.createRouter(ROW_TYPE, 8).applyAsInt(row(7L, "заказ-42", "created"))).isEqualTo(3);
        assertThat(assertThrows(IllegalArgumentException.class, () -> restored.createRouter(ROW_TYPE, 4)))
                .hasMessageContaining("bucket count 8").hasMessageContaining("tablet count 4");
    }

    @Test
    void rejectsInvalidKeys() {
        assertThrows(IllegalArgumentException.class, () -> new YtQueueHashPartitioner(List.of(), null));
        assertThrows(IllegalArgumentException.class, () -> YtQueueHashPartitioner.of("order_id", "order_id"));
        assertThrows(IllegalArgumentException.class, () -> new YtQueueHashPartitioner(List.of("order_id"), 0));
        assertThrows(IllegalArgumentException.class, () -> YtQueueHashPartitioner.of("missing").validate(ROW_TYPE));
        assertThrows(IllegalArgumentException.class, () -> YtQueueHashPartitioner.of("amount").validate(ROW_TYPE));
        assertThrows(IllegalArgumentException.class, () -> YtQueueHashPartitioner.of("raw").validate(ROW_TYPE));
    }

    private static GenericRowData row(long tenantId, String orderId, String payload) {
        return GenericRowData.of(tenantId, orderId == null ? null : StringData.fromString(orderId),
                StringData.fromString(payload), null, null, null);
    }
}
