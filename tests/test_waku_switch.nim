{.used.}

import
  std/[os, strutils],
  testutils/unittests,
  chronos,
  libp2p/builders,
  libp2p/protocols/connectivity/autonat/client,
  libp2p/protocols/connectivity/relay/relay,
  libp2p/protocols/connectivity/relay/client,
  stew/byteutils
import
  logos_delivery/waku/node/waku_switch,
  ./testlib/common,
  ./testlib/testasync,
  ./testlib/wakucore

proc newCircuitRelayClientSwitch(relayClient: RelayClient): Switch =
  SwitchBuilder
    .new()
    .withRng(rng())
    .withAddresses(@[MultiAddress.init("/ip4/0.0.0.0/tcp/0").tryGet()])
    .withTcpTransport()
    .withMplex()
    .withNoise()
    .withCircuitRelay(relayClient)
    .build()

const
  TlsKeyPath = currentSourcePath.parentDir() / "waku_relay/resources/test_key.pem"
  TlsCertPath = currentSourcePath.parentDir() / "waku_relay/resources/test_cert.pem"

suite "Waku Switch":
  asyncTest "Waku Switch works with AutoNat":
    ## Given
    let
      sourceSwitch = newTestSwitch()
      wakuSwitch = newWakuSwitch(rng = rng(), circuitRelay = Relay.new())
    await sourceSwitch.start()
    await wakuSwitch.start()

    ## When
    await sourceSwitch.connect(wakuSwitch.peerInfo.peerId, wakuSwitch.peerInfo.addrs)
    let ma = await AutonatClient.new().dialMe(
      sourceSwitch, wakuSwitch.peerInfo.peerId, wakuSwitch.peerInfo.addrs
    )

    ## Then
    check:
      ma == sourceSwitch.peerInfo.addrs[0]

    ## Teardown
    await allFutures(sourceSwitch.stop(), wakuSwitch.stop())

  asyncTest "Waku Switch acts as circuit relayer":
    ## Setup
    let
      wakuSwitch = newWakuSwitch(rng = rng(), circuitRelay = Relay.new())
      sourceClient = RelayClient.new()
      destClient = RelayClient.new()
      sourceSwitch = newCircuitRelayClientSwitch(sourceClient)
      destSwitch = newCircuitRelayClientSwitch(destClient)

    # Setup client relays
    sourceClient.setup(sourceSwitch)
    destClient.setup(destSwitch)

    await allFutures(wakuSwitch.start(), sourceSwitch.start(), destSwitch.start())

    ## Given
    let
      # Create a relay address to destSwitch using wakuSwitch as the relay
      addrs = MultiAddress
        .init(
          $wakuSwitch.peerInfo.addrs[0] & "/p2p/" & $wakuSwitch.peerInfo.peerId &
            "/p2p-circuit"
        )
        .get()
      msg = "Just one relay away..."

    # Create a custom protocol
    let customProtoCodec = "/vac/waku/test/1.0.0"
    var
      completionFut = newFuture[bool]()
      proto = new LPProtocol
    proto.codec = customProtoCodec
    proto.handler = proc(
        conn: Connection, proto: string
    ) {.async: (raises: [CancelledError]).} =
      try:
        assert (await conn.readLp(1024)) == msg.toBytes()
      except LPStreamError:
        error "Connection read error", error = getCurrentExceptionMsg()
        assert false, getCurrentExceptionMsg()

      completionFut.complete(true)

    await proto.start()
    destSwitch.mount(proto)

    ## When
    # Connect destSwitch to the relay
    await destSwitch.connect(wakuSwitch.peerInfo.peerId, wakuSwitch.peerInfo.addrs)

    # Connect sourceSwitch to the relay
    await sourceSwitch.connect(wakuSwitch.peerInfo.peerId, wakuSwitch.peerInfo.addrs)

    # destClient reserves a slot on the relay.
    let rsvp =
      await destClient.reserve(wakuSwitch.peerInfo.peerId, wakuSwitch.peerInfo.addrs)

    # sourceSwitch dial destSwitch using the relay
    let conn =
      await sourceSwitch.dial(destSwitch.peerInfo.peerId, @[addrs], customProtoCodec)

    await conn.writeLp(msg)

    ## Then
    check:
      await completionFut.withTimeout(3.seconds)

    ## Teardown
    await allFutures(wakuSwitch.stop(), sourceSwitch.stop(), destSwitch.stop())

suite "Waku Switch - WSS transport":
  test "valid TLS key and certificate are accepted":
    check:
      SwitchBuilder.new().withWssTransport(TlsKeyPath, TlsCertPath).isOk()

  test "invalid TLS key is reported instead of swallowed":
    # A certificate is not a private key, so key parsing must fail.
    let res = SwitchBuilder.new().withWssTransport(TlsCertPath, TlsCertPath)
    check:
      res.isErr()
      res.error.contains("invalid TLS key")

  test "invalid TLS certificate is reported instead of swallowed":
    let res = SwitchBuilder.new().withWssTransport(TlsKeyPath, TlsKeyPath)
    check:
      res.isErr()
      res.error.contains("invalid TLS certificate")

  test "missing TLS key file is reported":
    let res = SwitchBuilder.new().withWssTransport("/nonexistent/key.pem", TlsCertPath)
    check:
      res.isErr()
      res.error.contains("failed to read TLS key file")

  test "newWakuSwitch fails on invalid TLS key":
    expect ValueError:
      discard newWakuSwitch(
        rng = rng(),
        circuitRelay = Relay.new(),
        wsAddress = Opt.some(MultiAddress.init("/ip4/127.0.0.1/tcp/0/wss").tryGet()),
        wssEnabled = true,
        secureKeyPath = TlsCertPath,
        secureCertPath = TlsCertPath,
      )

suite "Waku Switch ConnManager policy":
  test "defaultWatermarkPolicy enables trimming only with reachable headroom":
    let prod = defaultWatermarkPolicy(150, 75, outboundReserve = 25)
    require prod.isSome()
    check:
      prod.get().lowWater == 111
      prod.get().highWater == 124
      prod.get().highWater < 150 - 25
      prod.get().gracePeriod == WatermarkGracePeriod
      prod.get().silencePeriod == WatermarkSilencePeriod
      prod.get().periodicTrimInterval == WatermarkTrimInterval

    let cluster = defaultWatermarkPolicy(300, 100, outboundReserve = 33)
    require cluster.isSome()
    check:
      cluster.get().lowWater == 239
      cluster.get().highWater == 266

    let small = defaultWatermarkPolicy(16, 8, outboundReserve = 2)
    require small.isSome()
    check:
      small.get().lowWater == 11
      small.get().highWater == 13

    check:
      defaultWatermarkPolicy(150, 120, outboundReserve = 40).isNone()
      defaultWatermarkPolicy(100, 90).isNone()
      defaultWatermarkPolicy(150, 150, outboundReserve = 50).isNone()
      defaultWatermarkPolicy(5, 3, outboundReserve = 1).isNone()

  asyncTest "outboundReserve keeps outbound slots open and watermark trims lowest scored peers":
    let wm = WatermarkPolicy(
      lowWater: 3,
      highWater: 4,
      gracePeriod: ZeroDuration,
      silencePeriod: ZeroDuration,
      periodicTrimInterval: 30.seconds,
    )
    let server = newWakuSwitch(
      rng = rng(),
      circuitRelay = Relay.new(),
      maxConnections = 5,
      outboundReserve = 1,
      watermark = Opt.some(wm),
    )
    let inbound = @[
      newTestSwitch(),
      newTestSwitch(),
      newTestSwitch(),
      newTestSwitch(),
      newTestSwitch(),
    ]
    let outbound = newTestSwitch()

    await server.start()
    for s in inbound:
      await s.start()
    await outbound.start()
    defer:
      var stops = @[server.stop(), outbound.stop()]
      for s in inbound:
        stops.add(s.stop())
      await allFutures(stops)

    for i in 0 ..< 4:
      await inbound[i].connect(server.peerInfo.peerId, server.peerInfo.addrs)
    checkUntilTimeout:
      server.connManager.connectedPeers().len == 4
      server.connManager.availableSlots(Direction.In) == 0
      server.connManager.availableSlots(Direction.Out) == 1

    # Inbound ceiling is maxConnections - outboundReserve = 4, so the 5th inbound fails.
    var fifthRejected = false
    try:
      await inbound[4].connect(server.peerInfo.peerId, server.peerInfo.addrs)
    except DialFailedError:
      fifthRejected = true
    check:
      fifthRejected
      not server.isConnected(inbound[4].peerInfo.peerId)

    server.connManager.protect(inbound[0].peerInfo.peerId, "static")
    server.connManager.tagPeer(inbound[1].peerInfo.peerId, "mesh:/test", 50)

    # Dialing outbound uses the reserved slot and pushes total past highWater (4),
    # triggering ConnManager to trim the two untagged inbound peers down to lowWater (3).
    await server.connect(outbound.peerInfo.peerId, outbound.peerInfo.addrs)
    checkUntilTimeout:
      server.connManager.connectedPeers().len == 3
      not server.isConnected(inbound[2].peerInfo.peerId)
      not server.isConnected(inbound[3].peerInfo.peerId)
    check:
      server.isConnected(inbound[0].peerInfo.peerId)
      server.isConnected(inbound[1].peerInfo.peerId)
      server.isConnected(outbound.peerInfo.peerId)
