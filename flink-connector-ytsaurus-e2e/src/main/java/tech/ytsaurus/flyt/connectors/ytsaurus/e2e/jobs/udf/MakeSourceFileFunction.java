package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.udf;

import java.io.File;

import lombok.SneakyThrows;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.util.FileUtils;

public class MakeSourceFileFunction extends ScalarFunction {
    @SneakyThrows
    public String eval(String path, String source) {
        File sourceFile = new File(path);
        sourceFile.getParentFile().mkdirs();
        sourceFile.createNewFile();
        FileUtils.writeFileUtf8(sourceFile, source);
        return sourceFile.getPath();
    }
}
