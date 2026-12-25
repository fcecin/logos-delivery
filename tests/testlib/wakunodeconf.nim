## Node configuration helpers for tests.
## Builds `KernelConf` and `LogosDeliveryConf` with in-memory storage and NAT off.

{.push raises: [].}

import std/net, results
import
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/[kernel_conf, value_parsers],
  logos_delivery/waku/persistency/persistency

export logos_delivery_conf, modes, kernel_conf, value_parsers

const TestClusterId* = 3'u16

proc defaultTestWakuNodeConf*(
    mode = LogosDeliveryMode.Core, numShards: uint16 = 1, rest = false
): KernelConf =
  let sharding =
    if numShards != 0'u16:
      ShardingConf.autoSharding(numShards = numShards)
    else:
      ShardingConf(kind: StaticSharding)
  let restOpt =
    if rest:
      Opt.some(
        RestServerConf(
          listenAddress: static parseIpAddress("127.0.0.1"),
          port: Port(0),
          relayCacheCapacity: 50'u32,
          messagingCacheCapacity: 50'u32,
        )
      )
    else:
      Opt.none(RestServerConf)
  return KernelConf(
    networkConf: NetworkConf(
      clusterId: TestClusterId,
      sharding: sharding,
      discovery: DiscoveryNetworkConf(discv5: true),
    ),
    protocolsConf: ProtocolsConf.init(mode),
    nodeConf: NodeConf(
      transport: TransportConf(
        address: static parseIpAddress("0.0.0.0"),
        tcpPort: Port(0),
        nat: NatStrategy(kind: NatNone),
      ),
      discovery: DiscoveryNodeConf(discv5UdpPort: Port(0), peerExchange: true),
      storagePath: InMemoryStoragePath,
      rest: restOpt,
    ),
  )

func testNodeConf*(kernel: KernelConf, messagingApi = true): LogosDeliveryConf =
  if messagingApi:
    return
      LogosDeliveryConf(kernelConf: kernel, messagingConf: Opt.some(MessagingConf()))
  return LogosDeliveryConf(kernelConf: kernel)

proc defaultTestNodeConf*(
    mode = LogosDeliveryMode.Core,
    numShards: uint16 = 1,
    messagingApi = true,
    rest = false,
): LogosDeliveryConf =
  return testNodeConf(defaultTestWakuNodeConf(mode, numShards, rest), messagingApi)

{.pop.}
