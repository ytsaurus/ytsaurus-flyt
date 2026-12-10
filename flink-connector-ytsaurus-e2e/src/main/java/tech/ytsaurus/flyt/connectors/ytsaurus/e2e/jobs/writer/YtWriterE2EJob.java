package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.writer;

import org.apache.flink.table.api.TableDescriptor;

import tech.ytsaurus.flyt.connectors.ytsaurus.YTsaurusDynamicTableFactory;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.extractor.OptionsCredentialsProvider;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.FlinkE2EJob;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.utils.SchemaUtils;
import tech.ytsaurus.flyt.connectors.ytsaurus.utils.YtUtils;

import static org.apache.flink.table.api.Expressions.col;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.CREDENTIALS_SOURCE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PARTITION_KEY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PARTITION_SCALE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PATH;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PROXY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YSON_SCHEMA;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YT_TOKEN_OPTION;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YT_USERNAME_OPTION;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtTableAttributes.CUSTOM_ATTRIBUTES_PREFIX;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.utils.TableFactoryPropertyHelper.PROPERTIES_OPTION_PREFIX;

public class YtWriterE2EJob extends FlinkE2EJob<YtWriterE2EJobArgs> {
    protected YtWriterE2EJob() {
        super(new YtWriterE2EJobArgs());
    }

    public static void main(String[] args) {
        new YtWriterE2EJob().runJob(args);
    }

    public static YtWriterE2EJob localExecution() {
        return new YtWriterE2EJob();
    }

    @Override
    protected void configureJob() {
        statementSet.add(makeTableFromJson(args.getSource(), SchemaUtils.stringToSchema(args.getSourceSchema()))
                .select(col("*"))
                .insertInto(makeTargetTableDescriptor()));
    }

    private TableDescriptor makeTargetTableDescriptor() {
        TableDescriptor.Builder builder = TableDescriptor.forConnector(YTsaurusDynamicTableFactory.IDENTIFIER)
                .schema(SchemaUtils.stringToSchema(args.getTargetSchema()))
                .option(PROXY, args.getCluster())
                .option(PATH, args.getTargetFolder())
                .option(YSON_SCHEMA, args.getYsonSchema())
                .option(CREDENTIALS_SOURCE, OptionsCredentialsProvider.IDENTIFIER)
                .option(YT_USERNAME_OPTION, args.getUser())
                // Options work with the properties prefix.
                .option(PROPERTIES_OPTION_PREFIX + YT_TOKEN_OPTION.key(), "some_token")
                // Options with the properties prefix are not validated.
                .option(PROPERTIES_OPTION_PREFIX + "non-existent-option", "smth")
                .option(PROPERTIES_OPTION_PREFIX + CUSTOM_ATTRIBUTES_PREFIX + "compression_codec", "zstd_5");
        if (args.getPartitionKey() != null) {
            builder.option(PARTITION_KEY, args.getPartitionKey());
            builder.option(PARTITION_SCALE, args.getPartitionScale());
        }
        args.getTableConfig().toMap().forEach(builder::option);
        return builder.build();
    }

    @Override
    public void runJob(YtWriterE2EJobArgs args) {
        System.setProperty(YtUtils.RPC_PROXY_SELECTOR_CLASS_PROPERTY, args.getRpcProxySelectorClass().getName());
        try {
            super.runJob(args);
        } finally {
            System.clearProperty(YtUtils.RPC_PROXY_SELECTOR_CLASS_PROPERTY);
        }
    }
}
