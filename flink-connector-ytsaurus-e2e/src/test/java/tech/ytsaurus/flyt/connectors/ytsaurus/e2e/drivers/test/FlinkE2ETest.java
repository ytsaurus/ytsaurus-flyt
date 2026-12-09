package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test;

import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.connector.testframe.container.FlinkContainers;
import org.apache.flink.connector.testframe.container.FlinkContainersSettings;
import org.apache.flink.connector.testframe.container.TestcontainersSettings;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.test.util.JobSubmission;
import org.junit.jupiter.api.Assumptions;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Network;

import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.FlinkE2EJob;
import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.args.PassableJobArgs;

import static tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.E2EProperties.ENABLED_PROPERTY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.E2EProperties.INTERACTIVE_MODE_PROPERTY;
import static tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.E2EProperties.JOBS_JAR_PROPERTY;

/**
 * Base for tests that submit jobs to a Flink cluster in Docker containers.
 * The test classes share the containers, which are removed when the JVM exits.
 */
@Slf4j
public class FlinkE2ETest {
    protected static final String JOBS_JAR = System.getProperty(JOBS_JAR_PROPERTY);
    protected static final boolean INTERACTIVE_MODE = Boolean.getBoolean(INTERACTIVE_MODE_PROPERTY);
    protected static final Network NETWORK = Network.newNetwork();
    protected static final FlinkContainers FLINK = prepareFlinkContainers();

    private static FlinkContainers prepareFlinkContainers() {
        return FlinkContainers.builder()
                .withFlinkContainersSettings(FlinkContainersSettings.builder()
                        .baseImage("flink:1.20.1-scala_2.12-java11")
                        .setConfigOption(CoreOptions.FLINK_JVM_OPTIONS,
                                "-Dio.netty.tryReflectionSetAccessible=true -Dfile.encoding=UTF-8")
                        .build())
                .withTestcontainersSettings(TestcontainersSettings.builder()
                        .network(NETWORK)
                        // By default, Flink sets jobmanager.rpc.address to whatever `hostname` returns,
                        // so task managers do not find the job manager.
                        .environmentVariable("FLINK_PROPERTIES", "jobmanager.rpc.address: jobmanager")
                        .logger(LoggerFactory.getLogger(FlinkE2ETest.class))
                        .build())
                .build();
    }

    public static void setUp(Runnable preSetup) {
        Assumptions.assumeTrue(Boolean.getBoolean(ENABLED_PROPERTY),
                "E2E tests are disabled by default. Run them with -Pe2e.enabled=true");
        if (JOBS_JAR == null) {
            throw new IllegalStateException("e2e.jobsJar property is unset. "
                    + "Please, make sure you have correct gradle configuration");
        }
        preSetup.run();
    }

    @SneakyThrows
    public CompletableFuture<JobResult> submitJob(String className,
                                                  Consumer<JobSubmission.JobSubmissionBuilder> customizer) {
        // Tests that run jobs in their own JVM do not need the cluster.
        if (!FLINK.isStarted()) {
            FLINK.start();
        }
        Path jar = Path.of(JOBS_JAR);
        log.info("Submitting {} (of JAR at {})", className, jar);
        var builder = new JobSubmission.JobSubmissionBuilder(jar);
        builder.setDetached(true);
        builder.setMainClass(className);
        customizer.accept(builder);
        // Podman closes Docker API connections after 10 idle seconds. A ping on a closed connection
        // is repeated on a new one, while the jar upload just fails.
        FLINK.getJobManager().getDockerClient().pingCmd().exec();
        JobID jobID = FLINK.submitJob(builder.build());
        openJobInUI(jobID);
        return Objects.requireNonNull(FLINK.getRestClusterClient()).requestJobResult(jobID);
    }

    public <Args extends PassableJobArgs, Job extends FlinkE2EJob<Args>>
    JobResult submitJobAndAwait(Class<Job> jobClass, Args args) {
        return submitJobAndAwait(jobClass.getName(), args.toMap());
    }

    public void openJobInUI(JobID jobID) {
        if (INTERACTIVE_MODE) {
            InteractiveUtils.browseOrPrint(String.format("http://%s:%d/#/jobs/%s",
                    FLINK.getJobManagerHost(), FLINK.getJobManagerPort(), jobID));
        }
    }

    @SneakyThrows
    private JobResult submitJobAndAwait(String className, Map<String, String> arguments) {
        CompletableFuture<JobResult> future = submitJob(className, builder -> arguments.forEach(builder::addArgument));
        JobResult result = future.get();
        if (result.getSerializedThrowable().isPresent()) {
            throw result.getSerializedThrowable().get().deserializeError(ClassLoader.getSystemClassLoader());
        }
        return result;
    }
}
