package tech.ytsaurus.flyt.connectors.ytsaurus.producer;

import java.util.ArrayList;

import tech.ytsaurus.client.DefaultSerializationResolver;
import tech.ytsaurus.client.request.AbstractModifyRowsRequest;
import tech.ytsaurus.client.rpc.RpcClientRequestBuilder;
import tech.ytsaurus.rpcproxy.TReqModifyRows;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public final class ModifyRowsRequestBodies {
    private ModifyRowsRequestBodies() {
    }

    /** Fills the RPC request body the way the SDK does before sending the request. */
    @SuppressWarnings("unchecked")
    public static TReqModifyRows.Builder body(AbstractModifyRowsRequest<?, ?> request) {
        request.convertValues(DefaultSerializationResolver.getInstance());
        TReqModifyRows.Builder body = TReqModifyRows.newBuilder();
        RpcClientRequestBuilder<TReqModifyRows.Builder, ?> builder = mock(RpcClientRequestBuilder.class);
        when(builder.body()).thenReturn(body);
        when(builder.attachments()).thenReturn(new ArrayList<>());
        request.serializeRowsetTo(builder);
        return body;
    }
}
