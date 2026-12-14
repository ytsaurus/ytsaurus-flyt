package tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.extractor;

import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.OAuthCredentialsConfig;

public class EnvCredentialsProviderTest {
    @Test
    public void readsUsernameAndToken() {
        OAuthCredentialsConfig credentials = EnvCredentialsProvider.fromEnvironment(
                Map.of("YT_USERNAME", "sample_username", "YT_TOKEN", "sample_token"));
        Assertions.assertEquals("sample_username", credentials.getUsername());
        Assertions.assertEquals("sample_token", credentials.getToken());
    }

    @Test
    public void fallsBackToYtUser() {
        OAuthCredentialsConfig credentials = EnvCredentialsProvider.fromEnvironment(
                Map.of("YT_USER", "sample_user", "YT_TOKEN", "sample_token"));
        Assertions.assertEquals("sample_user", credentials.getUsername());
    }

    @Test
    public void prefersYtUsername() {
        OAuthCredentialsConfig credentials = EnvCredentialsProvider.fromEnvironment(
                Map.of("YT_USERNAME", "sample_username", "YT_USER", "sample_user"));
        Assertions.assertEquals("sample_username", credentials.getUsername());
    }
}
