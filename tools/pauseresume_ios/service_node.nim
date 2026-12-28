## Minimal standalone Core service node (Relay + Filter + Store + Lightpush)
## with a local HTTP control API for Android Emulator & iOS Simulator stress tests.
##
## Endpoints on http://127.0.0.1:<httpPort>:
##   GET  /info           -> peerId, tcpPort, quicPort, listenAddrs
##   GET  /peers          -> connected peer IDs and count
##   POST /publish        -> JSON {"contentTopic": "...", "payload": "..."} (UTF-8 payload)
##   POST /disconnect_all -> disconnects all connected peers from the service node
##   POST /quit           -> clean shutdown

import std/[json, net, os, sequtils, strutils, times]
import chronos, chronos/apps/http/httpserver, chronicles, results, stew/byteutils
import libp2p/[peerid, peerinfo, multiaddress]
import
  logos_delivery,
  logos_delivery/api/conf/[logos_delivery_conf, logos_delivery_conf_json],
  logos_delivery/waku/[
    waku_core, waku_node, waku_filter_v2, waku_archive, node/peer_manager,
    waku_archive/common,
  ]
import logos_delivery/waku/api/events/peer_events

logScope:
  topics = "pauseresume service_node"

proc nowWallMs(): int64 =
  int64(epochTime() * 1000.0)

proc main() {.async.} =
  let tcpPort = if paramCount() >= 1: parseInt(paramStr(1)) else: 60000
  let quicPort = if paramCount() >= 2: parseInt(paramStr(2)) else: 60001
  let httpPort = if paramCount() >= 3: parseInt(paramStr(3)) else: 18645
  let clusterId = if paramCount() >= 4: parseInt(paramStr(4)) else: 3
  let pubsubTopic = "/waku/2/rs/" & $clusterId & "/0"

  let confJson =
    %*{
      "mode": "Core",
      "listen-address": "0.0.0.0",
      "tcp-port": tcpPort,
      "quic-port": quicPort,
      "cluster-id": clusterId,
      "num-shards-in-network": 1,
      "shard": [0],
      "relay": true,
      "filter": true,
      "lightpush": true,
      "store": true,
      "store-message-db-url": "sqlite://:memory:",
      "discv5-discovery": false,
      "peer-exchange": true,
      "nat": "none",
      "local-storage-path": ":memory:",
      "log-level": "INFO",
      "dns-addrs-name-server": ["127.0.0.1"],
    }

  let ldConf = parseLogosDeliveryConf($confJson).valueOr:
    quit("parseLogosDeliveryConf failed: " & error)

  let ld = (await LogosDelivery.new(ldConf)).valueOr:
    quit("LogosDelivery.new failed: " & error)

  let peerListener = WakuPeerEvent.listen(
    ld.waku.node.brokerCtx,
    proc(evt: WakuPeerEvent) {.async: (raises: []), gcsafe.} =
      echo $(
        %*{
          "wall_ms": nowWallMs(),
          "service_event": "peer_event",
          "kind": $evt.kind,
          "peerId": $evt.peerId,
        }
      )
      stdout.flushFile()
  ).valueOr:
    quit("WakuPeerEvent.listen failed: " & error)
  discard peerListener

  (await ld.start()).isOkOr:
    quit("LogosDelivery.start failed: " & error)

  var quitEvent = newAsyncEvent()

  proc handleRequest(reqFence: RequestFence): Future[HttpResponseRef] {.async: (raises: [CancelledError]).} =
    if reqFence.isErr():
      return defaultResponse()
    let req = reqFence.get()
    try:
      let path = req.uri.path
      if path == "/info":
        let node = ld.waku.node
        let pid = $node.switch.peerInfo.peerId
        let addrs = node.switch.peerInfo.listenAddrs.mapIt($it)
        let body =
          %*{
            "peerId": pid,
            "tcpPort": tcpPort,
            "quicPort": quicPort,
            "pubsubTopic": pubsubTopic,
            "listenAddrs": addrs,
          }
        return await req.respond(Http200, $body, HttpTable.init([("Content-Type", "application/json")]))
      elif path == "/peers":
        let (inP, outP) = ld.waku.node.peerManager.connectedPeers()
        let allP = (inP & outP).mapIt($it)
        let body = %*{"wall_ms": nowWallMs(), "count": allP.len, "connected": allP}
        return await req.respond(Http200, $body, HttpTable.init([("Content-Type", "application/json")]))
      elif path == "/publish":
        let raw = bytesToString(await req.getBody())
        let j = parseJson(raw)
        let contentTopic = j.getOrDefault("contentTopic").getStr("/pauseresume/1/test/proto")
        let payloadStr = j.getOrDefault("payload").getStr("hello")
        let ts = getNowInNanosecondTime()
        let msg = WakuMessage(
          payload: toBytes(payloadStr),
          contentTopic: contentTopic,
          version: 0,
          timestamp: ts,
          ephemeral: false,
        )
        let msgHash = computeMessageHash(pubsubTopic, msg)
        # Archive directly AND push to filter/relay so both live filter peers and Store backfill see it
        let relayRes = await ld.waku.node.publish(Opt.some(pubsubTopic), msg)
        var relayErr = ""
        if relayRes.isErr():
          relayErr = relayRes.error
        # Ensure local filter + archive receive it even with 0 relay mesh peers
        if not ld.waku.node.wakuFilter.isNil():
          await ld.waku.node.wakuFilter.handleMessage(pubsubTopic, msg)
        if not ld.waku.node.wakuArchive.isNil():
          discard await ld.waku.node.wakuArchive.handleMessage(pubsubTopic, msg)
        let body =
          %*{
            "wall_ms": nowWallMs(),
            "msgHash": msgHash.to0xHex(),
            "timestamp": int64(ts),
            "contentTopic": contentTopic,
            "payload": payloadStr,
            "relayErr": relayErr,
          }
        echo $(%*{ "wall_ms": nowWallMs(), "service_event": "published", "payload": payloadStr, "msgHash": msgHash.to0xHex() })
        stdout.flushFile()
        return await req.respond(Http200, $body, HttpTable.init([("Content-Type", "application/json")]))
      elif path == "/disconnect_all":
        await ld.waku.node.peerManager.disconnectAllPeers()
        let body = %*{"wall_ms": nowWallMs(), "disconnected": true}
        return await req.respond(Http200, $body, HttpTable.init([("Content-Type", "application/json")]))
      elif path == "/quit":
        quitEvent.fire()
        return await req.respond(Http200, "{\"ok\":true}", HttpTable.init([("Content-Type", "application/json")]))
      else:
        return await req.respond(Http404, "{\"error\":\"not found\"}")
    except CancelledError as e:
      raise e
    except CatchableError as e:
      try:
        return await req.respond(Http500, $(%*{"error": e.msg}))
      except CatchableError:
        return defaultResponse()

  let httpAddr = initTAddress("127.0.0.1", Port(httpPort))
  let server = HttpServerRef.new(httpAddr, handleRequest).valueOr:
    quit("HttpServerRef.new failed: " & error)
  server.start()

  let pid = $ld.waku.node.switch.peerInfo.peerId
  echo $(
    %*{
      "wall_ms": nowWallMs(),
      "service_event": "ready",
      "peerId": pid,
      "tcpPort": tcpPort,
      "quicPort": quicPort,
      "httpPort": httpPort,
      "pubsubTopic": pubsubTopic,
    }
  )
  stdout.flushFile()

  await quitEvent.wait()
  await server.stop()
  await server.closeWait()
  when compiles(ld.close()):
    discard await ld.close()
  else:
    discard await ld.stop()

waitFor main()
