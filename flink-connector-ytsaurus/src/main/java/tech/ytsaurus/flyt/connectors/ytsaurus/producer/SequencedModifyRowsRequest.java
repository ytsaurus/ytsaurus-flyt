package tech.ytsaurus.flyt.connectors.ytsaurus.producer;

import tech.ytsaurus.client.request.ModifyRowsRequest;
import tech.ytsaurus.client.rpc.RpcClientRequestBuilder;
import tech.ytsaurus.rpcproxy.TReqModifyRows;

/**
 * Modification numbered within its transaction.
 *
 * <p>Modifications of a transaction are sent without waiting for each other and can reach the proxy out of
 * order. Unlike the C++ client, the Java SDK does not number them. With the numbers, the proxy applies the
 * modifications in the order they were sent. Numbering starts at zero in every transaction. The source id is
 * left unset because a transaction has a single writer.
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
