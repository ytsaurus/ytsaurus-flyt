package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test;

import lombok.experimental.UtilityClass;

@UtilityClass
public class E2EProperties {
    // Runs the tests only when set to 'true'.
    public static final String ENABLED_PROPERTY = "e2e.enabled";
    // If set to 'true', opens the Flink and YTsaurus web interfaces in a browser or prints their links.
    public static final String INTERACTIVE_MODE_PROPERTY = "e2e.interactive";
    // Path to the jar with the test jobs, set by the build.
    public static final String JOBS_JAR_PROPERTY = "e2e.jobsJar";
}
