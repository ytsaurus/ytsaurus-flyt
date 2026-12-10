package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.lookup;

import java.nio.file.Path;

import lombok.Value;
import tech.ytsaurus.ysontree.YTreeNode;
import tech.ytsaurus.ysontree.YTreeTextSerializer;

import static tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.TestResourceUtils.readResource;

@Value
public class LookupTestData {
    String prefix;
    String source;
    String lookupSchemaYson;
    String sourceSchema;
    String targetSchema;
    String targetSchemaYson;
    YTreeNode expectedData;

    public static LookupTestData fromTestResources(Path prefix, String testSize) {
        Path schemaPrefix = prefix.resolve("schema");
        Path dataPrefix = prefix.resolve(testSize);

        return new LookupTestData(prefix.toString(),
                readResource(dataPrefix.resolve("source_data.jsonl").toString()),
                readResource(schemaPrefix.resolve("lookup.yson").toString()),
                readResource(schemaPrefix.resolve("source.json").toString()),
                readResource(schemaPrefix.resolve("target.json").toString()),
                readResource(schemaPrefix.resolve("target.yson").toString()),
                YTreeTextSerializer.deserialize(readResource(dataPrefix.resolve("expected.yson").toString())));
    }
}
