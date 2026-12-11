package tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.extractor;

import java.util.Map;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.CredentialsProvider;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.OAuthCredentialsConfig;

public class EnvCredentialsProvider implements CredentialsProvider {
    private static final long serialVersionUID = 1L;

    public static final String IDENTIFIER = "env";

    private static final String YT_USERNAME_ENV = "YT_USERNAME";
    // The name YTsaurus clients use; flyt jobs get it from the operation's secure vault.
    private static final String YT_USER_ENV = "YT_USER";
    private static final String YT_TOKEN_ENV = "YT_TOKEN";

    @Override
    public String getProviderIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public OAuthCredentialsConfig getCredentials(String clusterName) {
        return fromEnvironment(System.getenv());
    }

    static OAuthCredentialsConfig fromEnvironment(Map<String, String> environment) {
        String username = environment.get(YT_USERNAME_ENV);
        return new OAuthCredentialsConfig(
                username != null ? username : environment.get(YT_USER_ENV),
                environment.get(YT_TOKEN_ENV));
    }
}
