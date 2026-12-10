package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.drivers.test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import lombok.SneakyThrows;
import lombok.experimental.UtilityClass;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

@UtilityClass
public class TestResourceUtils {
    @SneakyThrows
    public static String readResource(String name) {
        try (InputStream stream = TestResourceUtils.class.getClassLoader().getResourceAsStream(name)) {
            Objects.requireNonNull(stream, "Test resource not found: " + name);
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8).trim();
        }
    }

    @SneakyThrows
    public static <T> T readResourceJsonOrDefault(String name, Class<T> clazz, T defaultValue) {
        try (InputStream stream = TestResourceUtils.class.getClassLoader().getResourceAsStream(name)) {
            return stream == null ? defaultValue : new ObjectMapper().readValue(stream, clazz);
        }
    }
}
