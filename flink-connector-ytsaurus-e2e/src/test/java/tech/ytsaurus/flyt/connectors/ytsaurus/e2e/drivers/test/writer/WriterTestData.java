package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.writer;

import java.nio.file.Path;

import lombok.Value;
import tech.ytsaurus.ysontree.YTreeNode;
import tech.ytsaurus.ysontree.YTreeTextSerializer;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.partition.PartitionScale;

import static tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.TestResourceUtils.readResource;
import static tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.TestResourceUtils.readResourceJsonOrDefault;

@Value
public class WriterTestData {
    String prefix;
    String source;
    String ysonSchema;
    String sourceSchema;
    String targetSchema;
    YTreeNode expectedData;
    AdditionalParams additionalParams;

    @Value
    public static class AdditionalParams {
        String partitionKey = null;
        PartitionScale partitionScale = null;
    }

    public static WriterTestData fromTestResources(Path prefix, String dataset) {
        Path schemaPrefix = prefix.resolve("schema");
        Path dataPrefix = prefix.resolve(dataset);

        return new WriterTestData(prefix.toString(),
                readResource(dataPrefix.resolve("source_data.jsonl").toString()),
                readResource(schemaPrefix.resolve("yt.yson").toString()),
                readResource(schemaPrefix.resolve("source.json").toString()),
                readResource(schemaPrefix.resolve("target.json").toString()),
                YTreeTextSerializer.deserialize(readResource(dataPrefix.resolve("expected.yson").toString())),
                readResourceJsonOrDefault(schemaPrefix.resolve("additional.json").toString(),
                        AdditionalParams.class, new AdditionalParams()));
    }
}
