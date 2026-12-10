package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.utils;

import lombok.SneakyThrows;
import lombok.experimental.UtilityClass;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

@UtilityClass
public class SchemaUtils {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /**
     * Converts a JSON object of column names and SQL types to a Flink schema.
     *
     * @param schemaString JSON like {@code {"id":"BIGINT","name":"STRING"}}
     * @return schema with the columns in the order of the JSON object
     */
    @SneakyThrows
    public static Schema stringToSchema(String schemaString) {
        Schema.Builder builder = Schema.newBuilder();
        MAPPER.readTree(schemaString).fields().forEachRemaining(field ->
                builder.column(field.getKey(), DataTypes.of(field.getValue().asText())));
        return builder.build();
    }
}
