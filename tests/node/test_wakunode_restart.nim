{.used.}

import std/sequtils
import testutils/unittests, chronos
import libp2p/switch

import logos_delivery/waku/[waku_node, waku_core, net/net_config, node/peer_manager]
import ../testlib/[wakucore, wakunode]

suite "WakuNode - restart (#3979)":
  asyncTest "start -> stop -> start re-opens the listener promptly":
    ## A restart must not block on the relay-reconnect backoff.
    let
      node1 = newTestWakuNode(generateSecp256k1Key())
      node2 = newTestWakuNode(generateSecp256k1Key())

    (await node1.mountRelay()).isOkOr:
      raiseAssert "mountRelay node1: " & error
    (await node2.mountRelay()).isOkOr:
      raiseAssert "mountRelay node2: " & error

    await allFutures(node1.start(), node2.start())

    # node1 learns node2 as a relay peer, so a restart triggers reconnectRelayPeers.
    await node1.connectToNodes(@[node2.peerInfo.toRemotePeerInfo()])

    await node1.stop()

    # The restart must complete promptly and yield a usable, listening node.
    let startFut = node1.start()
    let restarted = await startFut.withTimeout(20.seconds)
    if not restarted:
      await startFut.cancelAndWait()

    check:
      restarted
      node1.started
      node1.switch.addressManager.boundAddrs.len > 0

    await allFutures(node1.stop(), node2.stop())

  asyncTest "a restart listens on the ports that the first start bound":
    ## The peers keep the addresses of a node that restarts.
    let node =
      newTestWakuNode(generateSecp256k1Key(), wsBindPort = Port(0), wsEnabled = true)
    await node.start()
    let
      bound = node.switch.addressManager.boundAddrs
      announced = node.announcedAddresses
    await node.stop()

    await node.start()
    check:
      bound.countIt(it.isP2pTcpAddress()) == 1
      bound.countIt(it.isWsAddress()) == 1
      bound.countIt(it.isQuicAddress()) == 1
      not bound.anyIt(it.hasZeroPort())
      node.switch.addressManager.boundAddrs == bound
      node.announcedAddresses == announced
    await node.stop()
