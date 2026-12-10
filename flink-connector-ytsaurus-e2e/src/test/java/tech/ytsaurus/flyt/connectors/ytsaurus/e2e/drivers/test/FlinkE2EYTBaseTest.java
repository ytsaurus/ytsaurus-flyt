package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test;

import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.BeforeAll;
import tech.ytsaurus.client.TestcontainersProxySelector;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.YTsaurusClientConfig;
import tech.ytsaurus.client.rpc.RpcOptions;
import tech.ytsaurus.client.rpc.YTsaurusClientAuth;
import tech.ytsaurus.core.cypress.YPath;

/** Base for tests that need a YTsaurus cluster. */
@Slf4j
public abstract class FlinkE2EYTBaseTest extends FlinkE2ETest {
    public static final YTContainers YT = prepareYTContainers();

    private static YTContainers prepareYTContainers() {
        var settings = YTContainers.YTContainersSettings.builder().network(NETWORK);
        if (!INTERACTIVE_MODE) {
            // The web interface is needed only to examine the results.
            settings.frontendSettings(null);
        }
        return YTContainers.builder().settings(settings.build()).build();
    }

    @BeforeAll
    public static void setUp() {
        FlinkE2ETest.setUp(() -> {
            if (!YT.isStarted()) {
                YT.start();
            }
        });
    }

    @SneakyThrows
    public static void openYPathInUI(YPath path) {
        if (INTERACTIVE_MODE) {
            YT.openPathInBrowser(path.toStableString());
            log.warn("Sleeping for a short period. "
                    + "If you wish to examine YTsaurus further, please, create a breakpoint");
            Thread.sleep(5_000);
        }
    }

    public static YTsaurusClient makeClient() {
        return YTsaurusClient.builder()
                .setAuth(YTsaurusClientAuth.builder()
                        .setUser(YTContainers.DEFAULT_USER)
                        .build())
                .setCluster(YT.getProxyURLForHost())
                .setConfig(YTsaurusClientConfig.builder()
                        .setRpcOptions(new RpcOptions()
                                .setRpcProxySelector(new TestcontainersProxySelector(YT.getRPCProxyURLForHost())))
                        .build())
                .build();
    }
}
