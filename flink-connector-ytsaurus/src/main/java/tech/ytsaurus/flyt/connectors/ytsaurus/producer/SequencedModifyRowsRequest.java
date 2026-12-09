package tech.ytsaurus.flyt.connectors.ytsaurus.producer;

import tech.ytsaurus.client.request.ModifyRowsRequest;
import tech.ytsaurus.client.rpc.RpcClientRequestBuilder;
import tech.ytsaurus.rpcproxy.TReqModifyRows;

/**
 * Modification with a sequence number, so the proxy applies the modifications of a transaction in order.
 * The source id is not set: a transaction has a single writer.
 */
final class SequencedModifyRowsRequest extends ModifyRowsRequest {
    private final long sequenceNumber;

    SequencedModifyRowsRequest(ModifyRowsRequest.Builder builder, long sequenceNumber) {
        super(builder);
        this.sequenceNumber = sequenceNumber;
    }

    @Override
    public void serializeRowsetTo(RpcClientRequestBuilder<TReqModifyRows.Builder, ?> builder) {
        super.serializeRowsetTo(builder);
        builder.body().setSequenceNumber(sequenceNumber);
    }
}
