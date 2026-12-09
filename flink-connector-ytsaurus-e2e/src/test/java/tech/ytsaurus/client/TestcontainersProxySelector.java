package tech.ytsaurus.client;

import java.util.List;

import tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test.FlinkE2EYTBaseTest;

/**
 * Directs clients outside Docker to the RPC proxy port published on the host.
 * The cluster advertises its RPC proxy by the Docker network address.
 */
public class TestcontainersProxySelector extends ProxySelector {
    private final HostPort proxyHostPort;

    public TestcontainersProxySelector(String proxyHostPort) {
        this.proxyHostPort = HostPort.parse(proxyHostPort);
    }

    // The connector creates the selector via reflection, see YtUtils.RPC_PROXY_SELECTOR_CLASS_PROPERTY.
    public TestcontainersProxySelector() {
        this(FlinkE2EYTBaseTest.YT.getRPCProxyURLForHost());
    }

    @Override
    void doRank(List<HostPort> availableProxies) {
        availableProxies.clear();
        availableProxies.add(proxyHostPort);
    }
}
