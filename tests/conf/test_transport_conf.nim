{.used.}

import std/[net, strutils], chronos, results, testutils/unittests
import
  logos_delivery/conf/node/transport_conf, logos_delivery/waku/waku_enr/capabilities

const PeerIdText = "16Uiu2HAmPLe7Mzm8TsYUubgCAW1aJoeFScxrLj8ppHFivPo97bUZ"

procSuite "TransportConf - external address":
  test "a concrete external endpoint counts as a configured external address":
    for transport in [
      TransportConf(nat: parseNatStrategy("extip:203.0.113.7").get()),
      TransportConf(dns4DomainName: "node.example.org"),
      TransportConf(extMultiAddrs: @["/dns4/node.example.org/tcp/443/wss"]),
      TransportConf(extMultiAddrs: @["/dnsaddr/node.example.org"]),
      TransportConf(extMultiAddrs: @["/ip4/203.0.113.7/udp/1/quic-v1"]),
      TransportConf(extMultiAddrs: @["/ip4/203.0.113.7/tcp/1/p2p/" & PeerIdText]),
      TransportConf(extMultiAddrs: @["/ip4/0.0.0.0/tcp/0", "/ip4/203.0.113.7/tcp/1"]),
    ]:
      check transport.hasConfiguredExternalAddress()

  test "an address that no peer can dial directly is no external address":
    let relayRoute = "/ip4/203.0.113.7/tcp/1/p2p/" & PeerIdText & "/p2p-circuit"
    for transport in [
      TransportConf(),
      TransportConf(nat: parseNatStrategy("any").get()),
      TransportConf(nat: parseNatStrategy("extip:0.0.0.0").get()),
      TransportConf(extMultiAddrs: @["/ip4/0.0.0.0/tcp/60000"]),
      TransportConf(extMultiAddrs: @["/ip4/203.0.113.7/tcp/0"]),
      TransportConf(extMultiAddrs: @[relayRoute]),
      TransportConf(extMultiAddrs: @[relayRoute & "/p2p/" & PeerIdText]),
      TransportConf(extMultiAddrs: @["/unix/foo"]),
      TransportConf(extMultiAddrs: @["/dns4/a"]),
      TransportConf(extMultiAddrs: @["/ip4/203.0.113.7"]),
      TransportConf(extMultiAddrs: @["/ip4/203.0.113.7/udp/1"]),
    ]:
      check not transport.hasConfiguredExternalAddress()

suite "TransportConf - net config":
  asyncTest "extip wins over the dns4 name, which is not resolved":
    let transport = TransportConf(
      nat: parseNatStrategy("extip:203.0.113.7").get(),
      dns4DomainName: "thisdomain.invalid",
    )
    let net = (
      await transport.netConfig(1'u16, Opt.some(Port(0)), CapabilitiesBitfield.init())
    ).expect("net config")
    check:
      net.extIp == Opt.some(parseIpAddress("203.0.113.7"))
      net.extPort == Opt.some(Port(60000))
      net.discv5UdpPort.isNone()

  asyncTest "without extip or dns4 no external endpoint is set":
    let net = (
      await TransportConf().netConfig(
        1'u16, Opt.some(Port(9000)), CapabilitiesBitfield.init()
      )
    ).expect("net config")
    check:
      net.extIp.isNone()
      net.extPort.isNone()
      net.discv5UdpPort == Opt.some(Port(9000))

  asyncTest "the dns4 name gives the external IP, and a failed lookup is an error":
    let net = (
      await TransportConf(dns4DomainName: "localhost").netConfig(
        1'u16, Opt.none(Port), CapabilitiesBitfield.init()
      )
    ).expect("net config")
    check:
      net.extIp == Opt.some(parseIpAddress("127.0.0.1"))
      net.extPort == Opt.some(Port(60000))

    let failed = await TransportConf(dns4DomainName: "thisdomain.invalid").netConfig(
      1'u16, Opt.none(Port), CapabilitiesBitfield.init()
    )
    check "could not resolve the dns4 domain name" in failed.errorOr("")
