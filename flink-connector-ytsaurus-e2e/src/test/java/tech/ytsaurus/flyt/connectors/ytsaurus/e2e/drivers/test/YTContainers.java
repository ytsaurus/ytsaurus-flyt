package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test;

import java.time.Duration;

import lombok.Builder;
import lombok.Getter;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;

/** Local YTsaurus cluster and, optionally, its web interface in Docker containers. */
@Slf4j
@Getter
public class YTContainers {
    public static final String DEFAULT_USER = "root";

    @Value
    @Builder(toBuilder = true)
    public static class YTContainersSettings {
        Network network;
        @Builder.Default
        YTBackendContainerSettings backendSettings = YTBackendContainerSettings.builder().build();
        @Builder.Default
        YTFrontendContainerSettings frontendSettings = YTFrontendContainerSettings.builder().build();
    }

    @Value
    @Builder(toBuilder = true)
    public static class YTBackendContainerSettings {
        public static final int PROXY_PORT = 80;
        public static final int RPC_PROXY_PORT = 8002;
        @Builder.Default
        String image = "ghcr.io/ytsaurus/local:stable";
        @Builder.Default
        String networkAlias = "yt-backend";
    }

    @Value
    @Builder(toBuilder = true)
    public static class YTFrontendContainerSettings {
        public static final int PORT = 80;
        @Builder.Default
        String image = "ghcr.io/ytsaurus/ui:stable";
        @Builder.Default
        String networkAlias = "yt-frontend";
    }

    protected final GenericContainer<?> backendContainer;
    protected final YTContainersSettings settings;
    protected GenericContainer<?> frontendContainer;
    protected boolean started = false;

    @Builder
    public YTContainers(YTContainersSettings settings) {
        this.settings = settings;
        this.backendContainer = configureYTBackendContainer();
    }

    public void start() {
        backendContainer.start();
        if (settings.getFrontendSettings() != null) {
            frontendContainer = configureYTFrontendContainer();
            frontendContainer.start();
        }
        started = true;
    }

    private GenericContainer<?> configureYTBackendContainer() {
        YTBackendContainerSettings backendSettings = settings.getBackendSettings();
        String hostname = backendSettings.getNetworkAlias();
        GenericContainer<?> container = new GenericContainer<>(backendSettings.getImage())
                .withExposedPorts(YTBackendContainerSettings.PROXY_PORT, YTBackendContainerSettings.RPC_PROXY_PORT)
                .withNetworkAliases(hostname)
                .withCommand(
                        "--fqdn", hostname,
                        "--proxy-config", String.format("{coordinator={public_fqdn=\"%s:%d\"}}",
                                hostname, YTBackendContainerSettings.PROXY_PORT),
                        "--rpc-proxy-count", "1",
                        "--rpc-proxy-port", String.valueOf(YTBackendContainerSettings.RPC_PROXY_PORT),
                        "--node-count", "1",
                        // Docker networks resolve container names to IPv4 addresses only.
                        "--address-resolver-config", "{enable_ipv4=%true;enable_ipv6=%false;}",
                        "--wait-tablet-cell-initialization")
                .waitingFor(Wait.forLogMessage("(?s).*Local YT started.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(5)))
                .withLogConsumer(new Slf4jLogConsumer(log).withPrefix("YT"));
        if (settings.getNetwork() != null) {
            container.withNetwork(settings.getNetwork());
        }
        return container;
    }

    private GenericContainer<?> configureYTFrontendContainer() {
        YTFrontendContainerSettings frontendSettings = settings.getFrontendSettings();
        GenericContainer<?> container = new GenericContainer<>(frontendSettings.getImage())
                .dependsOn(backendContainer)
                .withExposedPorts(YTFrontendContainerSettings.PORT)
                .withNetworkAliases(frontendSettings.getNetworkAlias())
                .withEnv("PROXY", getProxyURLForHost())
                .withEnv("PROXY_INTERNAL", getProxyURLForDocker())
                .withEnv("APP_ENV", "local")
                .withEnv("APP_INSTALLATION", "");
        if (settings.getNetwork() != null) {
            container.withNetwork(settings.getNetwork());
        }
        return container;
    }

    public String getProxyURLForHost() {
        return backendContainer.getHost() + ":" + backendContainer.getMappedPort(YTBackendContainerSettings.PROXY_PORT);
    }

    public String getRPCProxyURLForHost() {
        return backendContainer.getHost() + ":"
                + backendContainer.getMappedPort(YTBackendContainerSettings.RPC_PROXY_PORT);
    }

    public String getProxyURLForDocker() {
        return settings.getBackendSettings().getNetworkAlias() + ":" + YTBackendContainerSettings.PROXY_PORT;
    }

    public void openPathInBrowser(String path) {
        InteractiveUtils.browseOrPrint(String.format("http://%s:%d/ui/navigation?path=%s",
                frontendContainer.getHost(),
                frontendContainer.getMappedPort(YTFrontendContainerSettings.PORT),
                path));
    }
}
