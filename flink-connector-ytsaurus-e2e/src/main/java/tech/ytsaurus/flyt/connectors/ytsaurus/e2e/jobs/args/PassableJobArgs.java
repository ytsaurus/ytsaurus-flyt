package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.args;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import lombok.experimental.SuperBuilder;
import org.apache.flink.configuration.Configuration;
import picocli.CommandLine;

/** Job arguments that a test passes to a job running in the Flink containers. */
@SuperBuilder(toBuilder = true)
public class PassableJobArgs implements Serializable {
    // Applies only to jobs that run in the test JVM.
    protected Configuration tableConfig;

    protected PassableJobArgs() {
    }

    public Configuration getTableConfig() {
        if (tableConfig == null) {
            tableConfig = new Configuration();
        }
        return tableConfig;
    }

    /** Command line options of the job, quoted for the shell that starts it. */
    public Map<String, String> toMap() {
        Map<String, String> params = new HashMap<>();
        for (CommandLine.Model.OptionSpec arg : new CommandLine(this).getCommandSpec().options()) {
            Object value = arg.getValue();
            if (value != null) {
                params.put(arg.longestName(), "'" + value.toString().replace("'", "'\"'\"'") + "'");
            }
        }
        return params;
    }
}
