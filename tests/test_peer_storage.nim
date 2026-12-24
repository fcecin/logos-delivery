{.used.}

import
  results,
  stew/byteutils,
  testutils/unittests,
  eth/p2p/discoveryv5/enr,
  libp2p/crypto/crypto
import
  logos_delivery/waku/[
    common/databases/db_sqlite,
    node/peer_manager/peer_manager,
    node/peer_manager/peer_store/waku_peer_storage,
    waku_core/codecs,
    waku_enr,
  ],
  ./testlib/wakucore

suite "Peer Storage":
  test "Store, replace and retrieve from persistent peer storage":
    let
      database = SqliteDatabase.new(":memory:").tryGet()
      storage = WakuPeerStorage.new(database)[]

      # Test Peer
      peerLoc = MultiAddress.init("/ip4/127.0.0.1/tcp/0").tryGet()
      peerKey = generateSecp256k1Key()
      peer = PeerInfo.newSignedPeerInfo(peerKey, @[peerLoc]).get()
      peerProto = ProtoCodec("/waku/2/default-waku/codec")
      connectedness = Connectedness.CanConnect
      disconn = 999999
      pubsubTopics = @["/waku/2/rs/2/0", "/waku/2/rs/2/1"]

    # Create ENR
    var enrBuilder = EnrBuilder.init(peerKey)
    enrBuilder.withShardedTopics(pubsubTopics).expect("Valid topics")
    let record = enrBuilder.build().expect("Valid record")

    let stored = RemotePeerInfo(
      peerId: peer.peerId,
      addrs: @[peerLoc],
      enr: Opt.some(record),
      protocols: @[peerProto],
      publicKey: peerKey.getPublicKey().tryGet(),
      connectedness: connectedness,
      disconnectTime: disconn,
    )

    defer:
      storage.close()

    # Test insert and retrieve

    require storage.put(stored).isOk

    var responseCount = 0

    # Fetched variable from callback
    var resStoredInfo: RemotePeerInfo

    proc data(storedInfo: RemotePeerInfo) =
      responseCount += 1
      resStoredInfo = storedInfo

    let res = storage.getAll(data)

    check:
      res.isErr == false
      responseCount == 1
      resStoredInfo.peerId == peer.peerId
      resStoredInfo.addrs == @[peerLoc]
      resStoredInfo.protocols == @[peerProto]
      resStoredInfo.publicKey == peerKey.getPublicKey().tryGet()
      resStoredInfo.connectedness == connectedness
      resStoredInfo.disconnectTime == disconn

    assert resStoredInfo.enr.isSome(), "The ENR info wasn't properly stored"
    check:
      resStoredInfo.enr.get() == record

    # Test replace and retrieve (update an existing entry)
    stored.connectedness = CannotConnect
    stored.disconnectTime = disconn + 10
    stored.enr = Opt.none(Record)
    require storage.put(stored).isOk

    responseCount = 0
    proc replacedData(storedInfo: RemotePeerInfo) =
      responseCount += 1
      resStoredInfo = storedInfo

    let repRes = storage.getAll(replacedData)

    check:
      repRes.isErr == false
      responseCount == 1
      resStoredInfo.peerId == peer.peerId
      resStoredInfo.addrs == @[peerLoc]
      resStoredInfo.protocols == @[peerProto]
      resStoredInfo.publicKey == peerKey.getPublicKey().tryGet()
      resStoredInfo.connectedness == Connectedness.CannotConnect
      resStoredInfo.disconnectTime == disconn + 10
      resStoredInfo.enr.isNone()

  test "closing peer storage twice is idempotent":
    let
      database = SqliteDatabase.new(":memory:").tryGet()
      storage = WakuPeerStorage.new(database).tryGet()
      peerLoc = MultiAddress.init("/ip4/127.0.0.1/tcp/0").tryGet()
      peerKey = generateSecp256k1Key()
      peer = PeerInfo.newSignedPeerInfo(peerKey, @[peerLoc]).get()
      stored = RemotePeerInfo(
        peerId: peer.peerId,
        addrs: @[peerLoc],
        publicKey: peerKey.getPublicKey().tryGet(),
      )

    storage.put(stored).isOkOr:
      raiseAssert "put before close: " & error

    let baseStorage: PeerStorage = storage
    baseStorage.close()
    baseStorage.close()

    var loaded = 0
    proc onPeer(info: RemotePeerInfo) =
      inc loaded

    check:
      storage.put(stored).isErr()
      storage.getAll(onPeer).isErr()
      loaded == 0

  test "a peer that an older version stored keeps its protocols":
    # An older version wrote these bytes, and each protocol id in them is a string.
    let stored = hexToSeqByte(
      "0a27002508021221034646ae5047316b4230d0086c8acec687f00b1cd9d1dc634f6cb358ac0a9a" &
        "8fff1208047f00000106ea601a1b2f7661632f77616b752f73746f72652d71756572792f332e30" &
        "2e301a022f61222508021221034646ae5047316b4230d0086c8acec687f00b1cd9d1dc634f6cb3" &
        "58ac0a9a8fff280230bf843d"
    )

    let peer = RemotePeerInfo.decode(stored).expect("a stored peer")
    check:
      peer.protocols == @[WakuStoreCodec, ProtoCodec("/a")]
      peer.encode().expect("the bytes of the peer") == stored
