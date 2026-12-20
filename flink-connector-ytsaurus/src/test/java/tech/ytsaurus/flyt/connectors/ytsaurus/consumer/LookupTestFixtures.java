package tech.ytsaurus.flyt.connectors.ytsaurus.consumer;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.concurrent.RetryStrategy;
import tech.ytsaurus.TError;
import tech.ytsaurus.client.YTsaurusClient;
import tech.ytsaurus.client.rows.UnversionedRowset;
import tech.ytsaurus.core.common.YTsaurusError;
import tech.ytsaurus.core.common.YTsaurusErrorCode;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.ComplexYtPath;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.LookupMethod;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.CredentialsProvider;
import tech.ytsaurus.flyt.connectors.ytsaurus.common.credentials.OAuthCredentialsConfig;
import tech.ytsaurus.flyt.formats.yson.adapter.YTreeNodeDeserializationSchema;
import tech.ytsaurus.ysontree.YTree;
import tech.ytsaurus.ysontree.YTreeMapNode;
import tech.ytsaurus.ysontree.YTreeNode;

import static org.mockito.Mockito.mock;

final class LookupTestFixtures {

    static final RowData KEY = GenericRowData.of(1L);

    private static final String SCHEMA = "<>[{name=id;type=int64;sort_order=ascending};{name=value;type=string}]";

    private LookupTestFixtures() {
    }

    static YtRowDataLookupFunction newLookupFunction(
            ComplexYtPath path, YTsaurusClient client, RetryStrategy retryStrategy) {
        return new YtRowDataLookupFunction(
                new StubCredentialsProvider(),
                SCHEMA,
                path,
                LookupMethod.LOOKUP,
                null,
                new ValueDeserializer(),
                new String[]{"id", "value"},
                new DataType[]{DataTypes.BIGINT(), DataTypes.STRING()},
                new String[]{"id"},
                new DataType[]{DataTypes.BIGINT()},
                (RowType) DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("value", DataTypes.STRING())).getLogicalType(),
                false,
                false) {
            private static final long serialVersionUID = 1L;

            @Override
            protected YTsaurusClient createClient() {
                return client;
            }

            @Override
            protected RetryStrategy retryStrategy() {
                return retryStrategy;
            }
        };
    }

    static CompletableFuture<UnversionedRowset> rows(String... values) {
        List<YTreeMapNode> rows = Arrays.stream(values)
                .map(value -> YTree.mapBuilder().key("id").value(1L).key("value").value(value).buildMap())
                .collect(Collectors.toList());
        // A default answer instead of when(): stubbing inside another stub's thenReturn() fails.
        UnversionedRowset rowset = mock(UnversionedRowset.class, invocation ->
                invocation.getMethod().getName().equals("getYTreeRows") ? rows : null);
        return CompletableFuture.completedFuture(rowset);
    }

    static <T> CompletableFuture<T> unavailable() {
        return CompletableFuture.failedFuture(new YTsaurusError(TError.newBuilder()
                .setCode(YTsaurusErrorCode.Unavailable.getCode())
                .setMessage("cluster is unavailable")
                .build()));
    }

    static List<String> values(Collection<RowData> rows) {
        return rows.stream()
                .map(row -> row.getString(0).toString())
                .collect(Collectors.toList());
    }

    private static final class ValueDeserializer implements YTreeNodeDeserializationSchema {
        private static final long serialVersionUID = 1L;

        @Override
        public RowData deserialize(YTreeNode node) {
            return GenericRowData.of(StringData.fromString(node.mapNode().getOrThrow("value").stringValue()));
        }

        @Override
        public RowData deserialize(byte[] message) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isEndOfStream(RowData nextElement) {
            return false;
        }

        @Override
        public TypeInformation<RowData> getProducedType() {
            return TypeInformation.of(RowData.class);
        }
    }

    private static final class StubCredentialsProvider implements CredentialsProvider {
        private static final long serialVersionUID = 1L;

        @Override
        public String getProviderIdentifier() {
            return "stub";
        }

        @Override
        public OAuthCredentialsConfig getCredentials(String clusterName) {
            return null;
        }
    }
}
