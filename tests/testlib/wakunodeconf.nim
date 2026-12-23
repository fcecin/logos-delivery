## Node configuration helpers for tests.
## Returns `KernelConf` and `LogosDeliveryConf` with in-memory storage and NAT off.
## Override the returned configuration for anything else.

{.push raises: [].}

import std/net, results
import
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/[kernel_conf, kernel_conf_resolve],
  logos_delivery/waku/persistency/persistency

export logos_delivery_conf, modes, kernel_conf, kernel_conf_resolve

const TestClusterId* = 3'u16

proc defaultTestWakuNodeConf*(
    mode = LogosDeliveryMode.Core, numShards: uint16 = 1, rest = false
): KernelConf =
  var draft = KernelConfDraft.init(ephemeralPorts = true)
  draft.listenAddress = static parseIpAddress("0.0.0.0")
  draft.nat = NatStrategy(kind: NatNone)
  draft.storagePath = InMemoryStoragePath
  draft.clusterId = Opt.some(TestClusterId)
  draft.numShardsInNetwork = numShards
  draft.restEnabled = rest
  draft.restConf.listenAddress = static parseIpAddress("127.0.0.1")
  draft.restConf.port = Port(0) # bind to an ephemeral port
  let res = draft.resolve(mode = Opt.some(mode), logWarnings = false).valueOr:
    raiseAssert error
  return res.conf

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
