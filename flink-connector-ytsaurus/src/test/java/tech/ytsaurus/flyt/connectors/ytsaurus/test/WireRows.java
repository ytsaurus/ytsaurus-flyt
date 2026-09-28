package tech.ytsaurus.flyt.connectors.ytsaurus.test;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.mockito.Mockito;
import tech.ytsaurus.client.request.AbstractModifyRowsRequest;
import tech.ytsaurus.client.rows.UnversionedRowsetDeserializer;
import tech.ytsaurus.client.rows.WireProtocolReader;
import tech.ytsaurus.client.rpc.RpcClientRequestBuilder;
import tech.ytsaurus.rpcproxy.TReqModifyRows;
import tech.ytsaurus.ysontree.YTreeMapNode;

import static org.mockito.ArgumentMatchers.any;

/**
 * The writer sends pre-serialized requests, so tests read the rows back from the wire attachments.
 */
public final class WireRows {
    private WireRows() {
    }

    @SuppressWarnings("unchecked")
    public static List<YTreeMapNode> decode(AbstractModifyRowsRequest<?, ?> request) {
        AtomicReference<List<byte[]>> attachments = new AtomicReference<>();
        RpcClientRequestBuilder<TReqModifyRows.Builder, ?> rpcBuilder = Mockito.mock(RpcClientRequestBuilder.class);
        Mockito.doAnswer(invocation -> {
            attachments.set(invocation.getArgument(1));
            return null;
        }).when(rpcBuilder).setCompressedAttachments(any(), any());
        // Sequenced requests also write their number to the body
        Mockito.when(rpcBuilder.body()).thenReturn(TReqModifyRows.newBuilder());
        request.serializeRowsetTo(rpcBuilder);
        return new WireProtocolReader(attachments.get())
                .readUnversionedRowset(new UnversionedRowsetDeserializer(request.getSchema()))
                .getRowset()
                .getYTreeRows();
    }
}
