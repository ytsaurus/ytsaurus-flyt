package tech.ytsaurus.flyt.connectors.ytsaurus;

import java.util.HashMap;
import java.util.Map;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.FactoryUtil;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class YTsaurusDynamicTableFactoryTest {
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"true", "false"})
    void sinkPreservesWriteOrderUnlessDisabled(String preserveWriteOrder) {
        Map<String, String> options = new HashMap<>(Map.of(
                "connector", "ytsaurus",
                "proxy", "localhost:18000",
                "path", "//tmp/table",
                "schema", "[{name=id;type=int64}]",
                "credentials-source", "options",
                "username", "root",
                "token", "local-test"));
        if (preserveWriteOrder != null) {
            options.put("preserve-write-order", preserveWriteOrder);
        }
        ResolvedCatalogTable table = new ResolvedCatalogTable(
                CatalogTable.newBuilder()
                        .schema(Schema.newBuilder().column("id", DataTypes.BIGINT()).build())
                        .options(options)
                        .build(),
                ResolvedSchema.of(Column.physical("id", DataTypes.BIGINT())));

        DynamicTableSink sink = FactoryUtil.createDynamicTableSink(
                null, ObjectIdentifier.of("catalog", "database", "table"), table, Map.of(),
                new Configuration(), getClass().getClassLoader(), false);

        assertThat(sink).extracting("ytWriterOptions.preserveWriteOrder")
                .isEqualTo(!"false".equals(preserveWriteOrder));
    }
}
