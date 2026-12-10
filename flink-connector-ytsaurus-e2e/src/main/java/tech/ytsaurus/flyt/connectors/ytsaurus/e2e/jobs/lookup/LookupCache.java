package tech.ytsaurus.flyt.connectors.ytsaurus.e2e.jobs.lookup;

import java.util.Map;

import lombok.Getter;

public enum LookupCache {
    PARTIAL_ASYNC(Map.of("lookup.cache", "PARTIAL",
            "lookup.partial-cache.max-rows", "1000",
            "lookup.partial-cache.expire-after-access", "10m",
            "lookup.partial-cache.expire-after-write", "10m",
            "lookup.async", "true")),
    PARTIAL_SYNC(Map.of("lookup.cache", "PARTIAL",
            "lookup.partial-cache.max-rows", "1000",
            "lookup.partial-cache.expire-after-access", "10m",
            "lookup.partial-cache.expire-after-write", "10m")),
    FULL_SYNC(Map.of("lookup.cache", "FULL",
            "lookup.full-cache.periodic-reload.interval", "10m")),
    NONE_SYNC(Map.of("lookup.cache", "NONE")),
    NONE_ASYNC(Map.of("lookup.cache", "NONE",
            "lookup.async", "true"));

    @Getter
    private final Map<String, String> cacheConfig;

    LookupCache(Map<String, String> cacheConfig) {
        this.cacheConfig = cacheConfig;
    }
}
