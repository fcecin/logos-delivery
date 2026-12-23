## Unresolved kernel configuration overrides and defaults.

{.push raises: [].}

import std/net
import logos_delivery/conf/kernel_conf, logos_delivery/waku/persistency/persistency

export kernel_conf

const
  DefaultRestAddress = static parseIpAddress("127.0.0.1")
  DefaultRestPort = Port(8645)
  DefaultRestRelayCacheCapacity = 50'u32
  DefaultRestMessagingCacheCapacity = 50'u32
  DefaultMetricsAddress = static parseIpAddress("127.0.0.1")
  DefaultMetricsPort = Port(8008)
  DefaultWebsocketPort = Port(8000)

type KernelConfDraft* = object
  ## Direct, non-overlapping config overrides resolved into `KernelConf`.
  ## Every exported field has one unambiguous owner and is read by `resolve`.
  ephemeralPorts: bool

  # Direct node settings passed straight into `KernelConf.nodeConf`.
  nodeKey*: Opt[PrivateKey]
  log*: LogConf
  peerManager*: PeerManagerConf
  subscriptions*: SubscriptionsConf
  archive*: ArchiveConf
  rln*: RlnConf = RlnConf(ethClientUrls: @[DefaultEthClientUrl])
  rateLimits*: seq[string]
  storagePath*: string = DefaultStoragePath

  # Direct transport fields (websocket is owned by the `ws*` switch group below).
  listenAddress*: IpAddress = TransportConf().address
  tcpPort*: Port = TransportConf().tcpPort
  nat*: NatStrategy = NatStrategy(kind: NatAny)
  extMultiAddrs*: seq[string]
  dnsNameServers*: seq[IpAddress]
  dns4DomainName*: string
  circuitRelayClient*: bool
  quic*: bool = TransportConf().quic
  quicPort*: Opt[Port]

  # Direct discovery fields (peerExchange & kademliaInPlugin are owned by Opt switches).
  enrTreeUrl*: string
  discv5UdpPort*: Port = DiscoveryNodeConf().discv5UdpPort
  discv5EnrAutoUpdate*: bool
  peerExchangeNode*: string
  kademliaRandomLookupIntervalSec*: uint32 =
    DiscoveryNodeConf().kademliaRandomLookupIntervalSec
  kademliaServiceLookupIntervalSec*: uint32 =
    DiscoveryNodeConf().kademliaServiceLookupIntervalSec

  # Direct protocol client/node fields (service switches live in Opt fields below).
  storeNode*: string
  configuredStoreNodesOnly*: bool
  filterNode*: string
  lightpushNode*: string
  mixKey*: Opt[string]
  mixAllowAllAddresses*: bool
  mixRlnRegistryId*: string

  # Direct network fields not governed by presets.
  protectedShards*: seq[ProtectedShard]
  mixRlnIdentifierHex*: string = DefaultMixRlnIdentifierHex
  mixRlnMetadataTopic*: string

  # Network preset and overrides that interact with preset expansion.
  preset*: string
  clusterId*: Opt[uint16]
  maxMessageSize*: string
  numShardsInNetwork*: uint16
  autoshardingShards*: seq[uint16]
  extraListenShards*: seq[uint16]
  userEntryNodes*: seq[string]
  userKadBootstrapNodes*: seq[string]
  userMixNodes*: seq[MixNodePubInfo]

  # Tri-state protocol/discovery switches resolved against mode, preset, and defaults.
  relay*: Opt[bool]
  filter*: Opt[bool]
  lightpush*: Opt[bool]
  store*: Opt[bool]
  discv5Discovery*: Opt[bool]
  peerExchange*: Opt[bool]
  enableKadDiscovery*: Opt[bool]
  pluginKadDiscovery*: Opt[bool]
  rendezvous*: Opt[bool]
  mix*: Opt[bool]
  mixKeyRotation*: Opt[bool]

  # RLN network overrides resolved against preset RLN mandates.
  rlnRelay*: Opt[bool]
  rlnDisableValidation*: Opt[bool]
  rlnEthContractAddress*: string
  rlnChainId*: uint
  rlnEpochSizeSec*: Opt[uint64]

  # Optional sub-configurations materialized only when their toggle is enabled.
  wsEnabled*: bool
  wsSecure*: bool
  wsPort*: Port = DefaultWebsocketPort
  wsKeyPath*: string
  wsCertPath*: string

  restEnabled*: bool
  restConf*: RestServerConf = RestServerConf(
    listenAddress: DefaultRestAddress,
    port: DefaultRestPort,
    relayCacheCapacity: DefaultRestRelayCacheCapacity,
    messagingCacheCapacity: DefaultRestMessagingCacheCapacity,
  )

  metricsEnabled*: bool
  metricsConf*: MetricsServerConf =
    MetricsServerConf(httpAddress: DefaultMetricsAddress, httpPort: DefaultMetricsPort)

  storeSyncEnabled*: bool
  storeSyncConf*: StoreSyncConf

func ephemeralPorts*(draft: KernelConfDraft): bool =
  draft.ephemeralPorts

func init*(T: type KernelConfDraft, ephemeralPorts = false): KernelConfDraft =
  ## Initializes a draft with kernel defaults, or ephemeral bind ports when requested.
  var draft = KernelConfDraft(ephemeralPorts: ephemeralPorts)
  if ephemeralPorts:
    draft.tcpPort = Port(0)
    draft.discv5UdpPort = Port(0)
    draft.wsPort = Port(0)
  return draft

{.pop.}
