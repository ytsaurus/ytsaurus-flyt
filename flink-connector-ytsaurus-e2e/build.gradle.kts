val flinkVersion = "1.20.1"
val e2eEnabled = providers.gradleProperty("e2e.enabled").map { it.toBoolean() }.getOrElse(false)

dependencies {
    implementation(project(":flink-connector-ytsaurus"))
    implementation(project(":flink-yson"))
    implementation("info.picocli:picocli:4.7.7")

    compileOnly("org.apache.flink:flink-table-api-java-bridge:$flinkVersion")
    compileOnly("org.projectlombok:lombok:1.18.20")
    annotationProcessor("org.projectlombok:lombok:1.18.20")

    testImplementation("org.apache.flink:flink-clients:$flinkVersion")
    testImplementation("org.apache.flink:flink-connector-base:$flinkVersion")
    testImplementation("org.apache.flink:flink-connector-test-utils:$flinkVersion")
    testImplementation("org.apache.flink:flink-table-api-java-bridge:$flinkVersion")
    testImplementation("org.apache.flink:flink-table-runtime:$flinkVersion")
    testRuntimeOnly("org.apache.flink:flink-connector-files:$flinkVersion")
    testRuntimeOnly("org.apache.flink:flink-json:$flinkVersion")
    testRuntimeOnly("org.apache.flink:flink-table-planner-loader:$flinkVersion")
    testImplementation("org.testcontainers:testcontainers:1.21.4")
    // commons-compress 1.26.0 from Flink needs it to pack the Flink image, but declares it optional.
    testRuntimeOnly("commons-codec:commons-codec:1.16.1")
    testImplementation(platform("org.junit:junit-bom:5.9.1"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core:3.23.1")
    testCompileOnly("org.projectlombok:lombok:1.18.20")
    testAnnotationProcessor("org.projectlombok:lombok:1.18.20")
}

// Flink containers run the test jobs from this jar.
tasks.shadowJar {
    isZip64 = true
    mergeServiceFiles()
}

tasks.test {
    systemProperty("e2e.jobsJar", tasks.shadowJar.get().archiveFile.get().asFile.path)
    if (e2eEnabled) {
        dependsOn(tasks.shadowJar)
        systemProperty("e2e.enabled", "true")
    }
    listOf("e2e.interactive", "e2e.logLevel").forEach { name ->
        providers.gradleProperty(name).orNull?.let { systemProperty(name, it) }
    }
}
