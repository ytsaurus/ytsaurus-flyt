package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.lookup;

import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;
import picocli.CommandLine;

import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.args.PassableJobArgs;

@EqualsAndHashCode(callSuper = true)
@Data
@NoArgsConstructor
@SuperBuilder
public class YtLookupE2EJobArgs extends PassableJobArgs {
    @CommandLine.Option(names = "--cluster", required = true)
    String cluster;
    @CommandLine.Option(names = "--user", required = true)
    String user;
    @CommandLine.Option(names = "--target-folder", required = true)
    String targetFolder;
    @CommandLine.Option(names = "--source", required = true)
    String sourceData;
    @CommandLine.Option(names = "--lookup-path", required = true)
    String lookupPath;
    @CommandLine.Option(names = "--source-schema", required = true)
    String sourceSchema;
    @CommandLine.Option(names = "--lookup-schema-yson", required = true)
    String lookupSchemaYson;
    @CommandLine.Option(names = "--target-schema", required = true)
    String targetSchema;
    @CommandLine.Option(names = "--target-schema-yson", required = true)
    String targetSchemaYson;
    @CommandLine.Option(names = "--lookup-cache", required = true)
    LookupCache lookupCache;
}
