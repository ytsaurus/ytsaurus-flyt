package tech.ytsaurus.flyt.connectors.ytsaurus.producer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;

import org.junit.jupiter.api.Test;
import tech.ytsaurus.client.ApiServiceClientImpl;
import tech.ytsaurus.client.DefaultSerializationResolver;
import tech.ytsaurus.client.request.ModifyRowsRequest;
import tech.ytsaurus.client.request.PreparedModifyRowRequest;
import tech.ytsaurus.client.rpc.RpcClient;
import tech.ytsaurus.client.rpc.RpcClientRequestControl;
import tech.ytsaurus.client.rpc.RpcCompression;
import tech.ytsaurus.client.rpc.RpcOptions;
import tech.ytsaurus.client.rpc.RpcRequest;
import tech.ytsaurus.core.GUID;
import tech.ytsaurus.core.tables.ColumnValueType;
import tech.ytsaurus.core.tables.TableSchema;
import tech.ytsaurus.rpcproxy.TReqModifyRows;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SequencedModifyRowsRequestTest {
    // The number is written by an override of SDK internals, so check the request the SDK actually sends.
    @Test
    void sdkSendsTheSequenceNumberWithTheRows() {
        List<RpcRequest<?>> sent = new ArrayList<>();
        RpcClient rpcClient = mock(RpcClient.class);
        when(rpcClient.send(any(), any(), any(), any())).thenAnswer(invocation -> {
            sent.add(invocation.getArgument(1));
            return mock(RpcClientRequestControl.class);
        });
        ApiServiceClientImpl client = new ApiServiceClientImpl(rpcClient, new RpcOptions(), Runnable::run,
                mock(ScheduledExecutorService.class), DefaultSerializationResolver.getInstance());
        TableSchema schema = TableSchema.builder().addValue("id", ColumnValueType.INT64).build();

        PreparedModifyRowRequest prepared = ModifyRowsRequest.builder()
                .setPath("//tmp/table")
                .setSchema(schema)
                .addInsert(Map.of("id", 1L))
                .build()
                .prepare(new RpcCompression(), DefaultSerializationResolver.getInstance());

        client.modifyRows(GUID.create(), new SequencedModifyRowsRequest(prepared, 3));

        assertThat(sent).hasSize(1);
        TReqModifyRows body = (TReqModifyRows) sent.get(0).body;
        assertThat(body.hasSequenceNumber()).isTrue();
        assertThat(body.getSequenceNumber()).isEqualTo(3);
        assertThat(body.hasSequenceNumberSourceId()).isFalse();
        assertThat(body.getRowModificationTypesCount()).isEqualTo(1);
        assertThat(sent.get(0).compressedAttachments).isNotEmpty();
    }
}
