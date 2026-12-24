package tech.ytsaurus.flyt.connectors.ytsaurus.consumer;

import java.io.IOException;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

import javax.annotation.Nullable;

import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.FutureUtils;
import org.apache.flink.util.function.SerializableFunction;

import tech.ytsaurus.flyt.connectors.ytsaurus.YtConnectorInfo;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.ComplexYtPath;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.utils.project.info.ProjectInfoUtils;
import tech.ytsaurus.flyt.connectors.ytsaurus.consumer.cluster.ClusterPickStrategy;

@Slf4j
public class YtRowDataMulticlusterLookupFunction extends AbstractYtRowDataLookupFunction {
    private static final Long REFRESH_TERMINATION_TIMEOUT_MS = 60_000L;
    private static final Long REFRESH_TIMEOUT_MS = 60_000L;
    private static final int MAX_LOOKUP_RETRIES = 3;

    private final SerializableFunction<String, YtRowDataLookupFunction> lookupFunctionFactory;
    private final ClusterPickStrategy clusterStrategy;
    private final ReadableConfig options;

    private transient ScheduledExecutorService clusterRefresher;
    private transient ReentrantReadWriteLock lookupLock;
    private transient AtomicReference<ClusterLookup> currentLookup;
    private transient Set<ClusterLookup> retiredLookups;
    private transient FunctionContext savedContext;
    private transient volatile boolean isRefreshing;

    public YtRowDataMulticlusterLookupFunction(
            ClusterPickStrategy clusterStrategy,
            SerializableFunction<String, YtRowDataLookupFunction> lookupFunctionFactory,
            ReadableConfig options) {
        Preconditions.checkNotNull(clusterStrategy);
        Preconditions.checkNotNull(lookupFunctionFactory);
        Preconditions.checkNotNull(options);
        this.clusterStrategy = clusterStrategy;
        this.lookupFunctionFactory = lookupFunctionFactory;
        this.options = options;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        this.savedContext = context;
        this.currentLookup = new AtomicReference<>();
        this.retiredLookups = ConcurrentHashMap.newKeySet();
        this.lookupLock = new ReentrantReadWriteLock();
        this.isRefreshing = false;
        this.clusterStrategy.open(options);
        refreshYtCluster();
        this.clusterRefresher = Executors.newScheduledThreadPool(1);
        this.clusterRefresher.scheduleWithFixedDelay(
                () -> {
                    try {
                        refreshYtCluster();
                    } catch (Exception e) {
                        log.error("Failed to refresh YT cluster for {}",
                                getPathString(currentLookup.get()), e);
                    }
                },
                clusterStrategy.getPollingPeriod().toMillis(),
                clusterStrategy.getPollingPeriod().toMillis(),
                TimeUnit.MILLISECONDS);
        ProjectInfoUtils.registerProjectInFlinkMetrics(YtConnectorInfo.MAVEN_NAME,
                YtConnectorInfo.VERSION,
                context::getMetricGroup);
    }

    @Override
    public void close() throws Exception {
        try {
            ClusterLookup current = currentLookup.get();
            if (current != null) {
                current.function.close();
            }
            retiredLookups.forEach(this::closeRetired);
        } finally {
            if (clusterRefresher != null) {
                clusterRefresher.shutdown();
                boolean terminated = clusterRefresher.awaitTermination(
                        REFRESH_TERMINATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (!terminated) {
                    log.warn("Failed to terminate lookup function for cluster {} (table: {})",
                            getCluster(currentLookup.get()),
                            getPathString(currentLookup.get()));
                    clusterRefresher.shutdownNow();
                } else {
                    log.info("Lookup function closed successfully for cluster {} (table: {})",
                            getCluster(currentLookup.get()),
                            getPathString(currentLookup.get()));
                }
            }
            clusterStrategy.close();
        }
    }

    @Override
    public CompletableFuture<Collection<RowData>> lookupAsync(RowData keyRow) {
        return lookupAsync(keyRow, 0);
    }

    private CompletableFuture<Collection<RowData>> lookupAsync(RowData keyRow, int attempt) {
        return startLookup(keyRow)
                .handle((rows, error) -> error == null
                        ? CompletableFuture.completedFuture(rows)
                        : retryAfterFailure(keyRow, attempt, error))
                .thenCompose(Function.identity());
    }

    /**
     * Holds the read lock only while the lookup starts, so a refresh retires a cluster after the
     * lookups already sent to it have registered as in flight.
     */
    private CompletableFuture<Collection<RowData>> startLookup(RowData keyRow) {
        lookupLock.readLock().lock();
        try {
            ClusterLookup current = currentLookup.get();
            CompletableFuture<Collection<RowData>> rows = current.function.lookupAsync(keyRow);
            current.inFlight.add(rows);
            rows.whenComplete((ignored, error) -> current.inFlight.remove(rows));
            return rows;
        } finally {
            lookupLock.readLock().unlock();
        }
    }

    private CompletableFuture<Collection<RowData>> retryAfterFailure(RowData keyRow, int attempt, Throwable error) {
        if (!isUnrecoverableYtError(error)) {
            return FutureUtils.completedExceptionally(error);
        }

        log.warn("Attempt {}/{}: Unrecoverable YT error during lookup at {}",
                attempt + 1, MAX_LOOKUP_RETRIES,
                getPathString(currentLookup.get()), error);

        return CompletableFuture.runAsync(this::refreshIfUnavailable, clusterRefresher)
                .thenCompose(ignored -> nextAttempt(keyRow, attempt + 1, error));
    }

    private CompletableFuture<Collection<RowData>> nextAttempt(RowData keyRow, int attempt, Throwable error) {
        if (attempt < MAX_LOOKUP_RETRIES) {
            return lookupAsync(keyRow, attempt);
        }
        return FutureUtils.completedExceptionally(new IOException(String.format(
                "Failed after %d lookup attempts at '%s'",
                MAX_LOOKUP_RETRIES, getPathString(currentLookup.get())), error));
    }

    private void refreshIfUnavailable() {
        ClusterLookup current = currentLookup.get();
        if (!clusterStrategy.isAvailable(current.cluster)) {
            log.error("Cluster {} is unavailable, triggering refresh (current={})",
                    current.cluster, getPathString(current));
            refreshYtCluster();
        }
    }

    @SneakyThrows
    private void refreshYtCluster() {
        if (isRefreshing) {
            log.debug("Refresh already in progress");
            return;
        }

        if (!lookupLock.writeLock().tryLock(REFRESH_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
            log.warn("Could not acquire write lock for refresh");
            return;
        }

        isRefreshing = true;
        try {
            ClusterLookup previous = currentLookup.get();
            log.info("Refreshing YT Cluster for lookup {}... current={}",
                    getPathString(previous),
                    getCluster(previous));

            String next = clusterStrategy.pickCluster();
            if (Objects.equals(next, getCluster(previous))) {
                return;
            }

            YtRowDataLookupFunction nextLookupFunction = null;

            try {
                nextLookupFunction = lookupFunctionFactory.apply(next);
                nextLookupFunction.open(savedContext);
            } catch (Exception e) {
                if (nextLookupFunction != null) {
                    try {
                        nextLookupFunction.close();
                    } catch (Exception ex) {
                        log.error("Failed to close partially initialized lookup function, next={}",
                                getPathString(nextLookupFunction),
                                ex);
                    }
                }
                log.error("Critical error during cluster refresh, current={}, next={}",
                        getPathString(previous),
                        getPathString(nextLookupFunction),
                        e);
                throw e;
            }

            ClusterLookup nextLookup = new ClusterLookup(next, nextLookupFunction);
            currentLookup.set(nextLookup);
            if (previous != null) {
                retire(previous);
            }

            log.info("Cluster changed from {} to {} (table was: {}, now: {})",
                    getCluster(previous), next,
                    getPathString(previous),
                    getPathString(nextLookup));
        } finally {
            isRefreshing = false;
            lookupLock.writeLock().unlock();
        }
    }

    /**
     * Closes the cluster's client once its in-flight lookups complete. Closing runs on the refresher
     * because the last lookup may complete on a thread of the client being closed.
     */
    private void retire(ClusterLookup lookup) {
        retiredLookups.add(lookup);
        CompletableFuture.allOf(lookup.inFlight.toArray(new CompletableFuture<?>[0]))
                .whenCompleteAsync((ignored, error) -> closeRetired(lookup), clusterRefresher);
    }

    private void closeRetired(ClusterLookup lookup) {
        if (!retiredLookups.remove(lookup)) {
            return;
        }
        try {
            lookup.function.close();
        } catch (Exception e) {
            log.error("Failed to close lookup function for cluster {} (table: {})",
                    lookup.cluster, getPathString(lookup), e);
        }
    }

    @Nullable
    private static String getCluster(@Nullable ClusterLookup lookup) {
        return Optional.ofNullable(lookup)
                .map(current -> current.cluster)
                .orElse(null);
    }

    private static String getPathString(@Nullable ClusterLookup lookup) {
        return getPathString(lookup == null ? null : lookup.function);
    }

    private static String getPathString(@Nullable YtRowDataLookupFunction function) {
        return Optional.ofNullable(function)
                .map(YtRowDataLookupFunction::getPath)
                .map(ComplexYtPath::toString)
                .orElse("<none>");
    }

    private static final class ClusterLookup {
        private final String cluster;
        private final YtRowDataLookupFunction function;
        private final Set<CompletableFuture<?>> inFlight = ConcurrentHashMap.newKeySet();

        private ClusterLookup(String cluster, YtRowDataLookupFunction function) {
            this.cluster = cluster;
            this.function = function;
        }
    }
}
