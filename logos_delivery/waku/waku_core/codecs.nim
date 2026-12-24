import libp2p/protocodec

export protocodec

const
  WakuRelayCodec* = ProtoCodec("/vac/waku/relay/2.0.0")
  WakuStoreCodec* = ProtoCodec("/vac/waku/store-query/3.0.0")
  WakuFilterSubscribeCodec* = ProtoCodec("/vac/waku/filter-subscribe/2.0.0-beta1")
  WakuFilterPushCodec* = ProtoCodec("/vac/waku/filter-push/2.0.0-beta1")
  WakuLightPushCodec* = ProtoCodec("/vac/waku/lightpush/3.0.0")
  WakuLegacyLightPushCodec* = ProtoCodec("/vac/waku/lightpush/2.0.0-beta1")
  WakuReconciliationCodec* = ProtoCodec("/vac/waku/reconciliation/1.0.0")
  WakuTransferCodec* = ProtoCodec("/vac/waku/transfer/1.0.0")
  WakuMetadataCodec* = ProtoCodec("/vac/waku/metadata/1.0.0")
  WakuPeerExchangeCodec* = ProtoCodec("/vac/waku/peer-exchange/2.0.0-alpha1")
  WakuRendezVousCodec* = ProtoCodec("/vac/waku/rendezvous/1.0.0")

  WakuCodecs* = [
    WakuRelayCodec, WakuStoreCodec, WakuFilterSubscribeCodec, WakuFilterPushCodec,
    WakuLightPushCodec, WakuLegacyLightPushCodec, WakuReconciliationCodec,
    WakuTransferCodec, WakuMetadataCodec, WakuPeerExchangeCodec, WakuRendezVousCodec,
  ]
