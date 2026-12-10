package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.lookup;

import java.util.stream.Collectors;

import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;

import tech.ytsaurus.flyt.connectors.ytsaurus.YTsaurusDynamicTableFactory;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.extractor.OptionsCredentialsProvider;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.FlinkE2EJob;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.utils.SchemaUtils;

import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.CREDENTIALS_SOURCE;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PATH;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.PROXY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YSON_SCHEMA;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YT_TOKEN_OPTION;
import static tech.ytsaurus.flyt.connectors.ytsaurus.common.YtConnectorOptions.YT_USERNAME_OPTION;

public class YtLookupE2EJob extends FlinkE2EJob<YtLookupE2EJobArgs> {
    protected YtLookupE2EJob() {
        super(new YtLookupE2EJobArgs());
    }

    public static void main(String[] args) {
        new YtLookupE2EJob().runJob(args);
    }

    @Override
    protected void configureJob() {
        Table sourceTable = makeTableFromJson(
                args.getSourceData(),
                SchemaUtils.stringToSchema(args.getSourceSchema()));
        tableEnv.createTemporaryView("source_raw", sourceTable);
        tableEnv.createTemporaryView("source_table",
                tableEnv.sqlQuery("SELECT *, PROCTIME() AS proctime FROM source_raw"));

        tableEnv.executeSql(String.format(
                "CREATE TABLE lookup_table ("
                        + "   lookup_str_value STRING,"
                        + "   str_value_extended STRING"
                        + ") WITH ("
                        + "   'connector' = '%s',"
                        + "   'proxy' = '%s',"
                        + "   'path' = '%s',"
                        + "   'schema' = '%s',"
                        + "   'credentials-source' = 'options',"
                        + "   'username' = '%s',"
                        + "   'token' = '',"
                        + "   'format' = 'yson',"
                        + "   %s"
                        + ")",
                YTsaurusDynamicTableFactory.IDENTIFIER,
                args.getCluster(),
                args.getLookupPath(),
                args.getLookupSchemaYson(),
                args.getUser(),
                args.getLookupCache().getCacheConfig().entrySet().stream()
                        .map(entry -> String.format("'%s' = '%s'", entry.getKey(), entry.getValue()))
                        .collect(Collectors.joining(","))));

        Table result = tableEnv.sqlQuery(
                "SELECT s.str_value, l.str_value_extended, s.int_value, s.double_value "
                        + "FROM source_table AS s "
                        + "LEFT JOIN lookup_table FOR SYSTEM_TIME AS OF s.proctime AS l "
                        + "ON l.lookup_str_value = s.str_value");
        statementSet.addInsert(makeTargetTableDescriptor(), result);
    }

    private TableDescriptor makeTargetTableDescriptor() {
        return TableDescriptor.forConnector(YTsaurusDynamicTableFactory.IDENTIFIER)
                .schema(SchemaUtils.stringToSchema(args.getTargetSchema()))
                .option(PROXY, args.getCluster())
                .option(PATH, args.getTargetFolder())
                .option(YSON_SCHEMA, args.getTargetSchemaYson())
                .option(CREDENTIALS_SOURCE, OptionsCredentialsProvider.IDENTIFIER)
                .option(YT_USERNAME_OPTION, args.getUser())
                .option(YT_TOKEN_OPTION, "it_does_not_matter")
                .build();
    }
}
