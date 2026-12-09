package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.writer;

import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;
import picocli.CommandLine;
import tech.ytsaurus.client.ProxySelector;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.partition.PartitionScale;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.args.PassableJobArgs;

@EqualsAndHashCode(callSuper = true)
@Data
@NoArgsConstructor
@SuperBuilder(toBuilder = true)
public class YtWriterE2EJobArgs extends PassableJobArgs {
    @CommandLine.Option(names = "--cluster", required = true)
    String cluster;
    @CommandLine.Option(names = "--user", required = true)
    String user;
    @CommandLine.Option(names = "--target-folder", required = true)
    String targetFolder;
    @CommandLine.Option(names = "--partition-key")
    String partitionKey;
    @CommandLine.Option(names = "--partition-scale")
    PartitionScale partitionScale;
    @CommandLine.Option(names = "--source", required = true)
    String source;
    @CommandLine.Option(names = "--yson-schema", required = true)
    String ysonSchema;
    @CommandLine.Option(names = "--source-schema", required = true)
    String sourceSchema;
    @CommandLine.Option(names = "--target-schema", required = true)
    String targetSchema;

    // Required when the job runs in the test JVM: the RPC proxy must be reachable from the host.
    Class<? extends ProxySelector> rpcProxySelectorClass;
}
