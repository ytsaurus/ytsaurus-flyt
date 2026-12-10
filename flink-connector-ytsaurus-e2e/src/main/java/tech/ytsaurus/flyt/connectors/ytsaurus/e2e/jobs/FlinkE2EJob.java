package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs;

import java.io.Serializable;
import java.util.UUID;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TablePipeline;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import picocli.CommandLine;

import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.args.PassableJobArgs;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.udf.MakeSourceFileFunction;

import static org.apache.flink.table.api.Expressions.call;
import static org.apache.flink.table.api.Expressions.col;
import static org.apache.flink.table.api.Expressions.row;

@Slf4j
public abstract class FlinkE2EJob<T extends PassableJobArgs> implements Serializable {
    protected StreamTableEnvironment tableEnv;
    protected StatementSet statementSet;
    protected T args;

    protected FlinkE2EJob(T defaultArgs) {
        this.args = defaultArgs;
    }

    public void runJob(String[] args) {
        new CommandLine(this.args).parseArgs(args);
        log.info("Job received arguments: {}", this.args);
        runJobInternal();
    }

    public void runJob(T args) {
        this.args = args;
        runJobInternal();
    }

    private void runJobInternal() {
        tableEnv = StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
        tableEnv.createTemporaryFunction("makeSourceFile", new MakeSourceFileFunction());
        statementSet = tableEnv.createStatementSet();
        configureJob();
        statementSet.execute().print();
    }

    protected abstract void configureJob();

    protected Table makeTableFromJson(String data, Schema schema) {
        String path = "/tmp/sources/" + UUID.randomUUID() + ".json";
        statementSet.add(fillInSourceFile(data, path));
        return tableEnv.from(TableDescriptor.forConnector("filesystem")
                .schema(schema)
                .option("path", path)
                .option("format", "json")
                .build());
    }

    private TablePipeline fillInSourceFile(String data, String filePath) {
        // The job manager lists the source files.
        new MakeSourceFileFunction().eval(filePath, data);
        // The task managers read them.
        return tableEnv.fromValues(row(filePath, data))
                .select(call("makeSourceFile", col("f0"), col("f1")))
                .insertInto(TableDescriptor.forConnector("blackhole").build());
    }
}
