package tech.ytsaurus.flyt.connectors.ytsaurus.producer;

import tech.ytsaurus.client.request.PreparedModifyRowRequest;
import tech.ytsaurus.client.rpc.RpcClientRequestBuilder;
import tech.ytsaurus.rpcproxy.TReqModifyRows;

/**
 * Modification with a sequence number, so the proxy applies the modifications of a transaction in order.
 * Wraps a prepared modification, so a retry re-sends the serialized rows under the number of the new transaction.
 * The source id is not set: a transaction has a single writer.
 */
final class SequencedModifyRowsRequest extends PreparedModifyRowRequest {
    private final long sequenceNumber;

    SequencedModifyRowsRequest(PreparedModifyRowRequest modification, long sequenceNumber) {
        super(modification.toBuilder());
        this.sequenceNumber = sequenceNumber;
    }

    @Override
    public void serializeRowsetTo(RpcClientRequestBuilder<TReqModifyRows.Builder, ?> builder) {
        super.serializeRowsetTo(builder);
        builder.body().setSequenceNumber(sequenceNumber);
    }
}
