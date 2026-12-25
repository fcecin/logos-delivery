## Node CLI, environment, and TOML configuration frontend.
## Lowers `NodeCliPanel` directly into pure `LogosDeliveryConf` domain structs.

{.push raises: [].}

import std/[os, strutils], knobs, knobs/expand, results
import
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/[messaging_conf, preset_resolve],
  logos_delivery/waku/persistency/persistency

export
  logos_delivery_conf, modes, preset_resolve, KnobLoadKind, KnobNotice, KnobNoticeLevel,
  logConfEntries, secret, reveal, EthRpcUrl

const
  NodeEnvvarPrefix* = "logos_delivery_node"
  DefaultRestAddress = static parseIpAddress("127.0.0.1")
  DefaultMetricsAddress = static parseIpAddress("127.0.0.1")

knobs NodeCliControls:
  configFile string, "Load config from TOML (CLI > env > TOML > preset > defaults)."
  messagingApi bool,
    "Mount the Messaging API (false runs kernel only).", default = false

knobs NodeMessagingOptions:
  reliability bool,
    "Confirm each send against a Store node: true|false.",
    alias = "reliabilityEnabled",
    default = DefaultReliability
  anonymityLevel AnonymityLevel,
    "Sender anonymity level: None, Preferred or Required.",
    default = DefaultAnonymityLevel

knobs NodeLogOptions:
  level LogLevel,
    "Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.",
    default = LogLevel.INFO
  format LogFormat, "Specifies log format: TEXT or JSON.", default = LogFormat.TEXT
  output string,
    "Where logs are written: stdout, stderr or a file path (empty keeps current)."

knobs NodePeerManagerOptions:
  maxConnections int,
    "Maximum allowed number of libp2p connections.",
    default = PeerManagerConf().maxConnections
  relayServiceRatio string,
    "Percentage ratio of relay peers to service peers.",
    default = PeerManagerConf().relayServiceRatio
  colocationLimit int,
    "Maximum allowed peers from the same IP (0 disables).",
    name = "ip-colocation-limit",
    alias = "colocationLimit",
    default = PeerManagerConf().colocationLimit
  relayShardedPeerManagement bool,
    "Enable shard-aware peer manager for relay protocol.",
    name = "relay-shard-manager",
    alias = "relayShardedPeerManagement"
  peerPersistence bool, "Enable peer persistence."

knobs NodeSubscriptionsOptions:
  shards seq[uint16], "Shard indices to subscribe to.", name = "shard", alias = "shards"
  contentTopics seq[string],
    "Default content topics to subscribe to.",
    name = "content-topic",
    alias = "contentTopics"

knobs NodeArchiveOptions:
  messageDbUrl string,
    "Database URL for the message store.", default = ArchiveConf().messageDbUrl
  messageRetentionPolicy string,
    "Message store retention policy (time:<seconds> and/or size:<n>MB|GB, separated by ';').",
    default = DefaultStoreRetentionPolicy
  messageDbVacuum bool, "Run SQLite vacuum on startup."
  maxNumDbConnections int,
    "Maximum number of database connections for store.",
    default = ArchiveConf().maxNumDbConnections
  priv messageDbMigration, bool, default = true

knobs NodeStoreSyncOptions:
  rangeSec uint32,
    "Time range in seconds covered by each store sync.",
    name = "range",
    default = StoreSyncConf().rangeSec
  intervalSec uint32,
    "Interval in seconds between store sync rounds.",
    name = "interval",
    default = StoreSyncConf().intervalSec
  relayJitterSec uint32,
    "Max message propagation jitter in seconds for store sync.",
    name = "relay-jitter",
    default = StoreSyncConf().relayJitterSec

knobs NodeRestOptions:
  allowOrigin seq[string], "Allowed CORS origins for the REST HTTP server."
  listenAddress IpAddress,
    "Listening address of the REST HTTP server.",
    name = "address",
    default = DefaultRestAddress
  port Port, "Listening port of the REST HTTP server.", default = Port(8645)
  admin bool, "Enable REST HTTP Admin API."
  relayCacheCapacity uint32,
    "Capacity of the Relay REST API message cache.", default = 50'u32
  messagingCacheCapacity uint32,
    "Capacity of the Messaging REST API received-messages cache.", default = 50'u32

knobs NodeMetricsOptions:
  httpAddress IpAddress,
    "Listening address of the metrics server.",
    name = "address",
    default = DefaultMetricsAddress
  httpPort Port,
    "Listening port of the metrics server.", name = "port", default = Port(8008)

knobs NodeRlnOptions:
  userMessageLimit Opt[uint64], "User message limit for RLN membership registration."
  credPath string, "Path for persisting RLN relay credentials."
  credPassword knobs.Secret[string], "Password for encrypting RLN credentials."
  credIndex Opt[uint],
    "Index of the on-chain RLN commitment to use.",
    name = "membership-index",
    alias = "rlnRelayCredIndex"
  ethClientUrls seq[EthRpcUrl],
    "HTTP address of an Ethereum testnet client.",
    name = "eth-client-address",
    alias = "ethClientUrls",
    default = @[EthRpcUrl(DefaultEthClientUrl)]

knobs NodeCliOptions:
  group log, NodeLogOptions, "log"
  group rln, NodeRlnOptions, "rln-relay"
  rlnEthContractAddress string,
    "RLN membership contract address.", name = "rln-relay-eth-contract-address"
  rlnChainId uint64,
    "Chain ID of the RLN membership contract.", name = "rln-relay-chain-id"
  rlnEpochSizeSec Opt[uint64],
    "RLN epoch size in seconds.",
    name = "rln-relay-epoch-sec",
    alias = "rlnEpochSizeSec"
  maxMessageSize string,
    "Max message size (e.g. 150KiB).", name = "max-msg-size", alias = "maxMessageSize"
  protectedShards seq[ProtectedShard],
    "Signed validation shards (shard:pubkey).",
    name = "protected-shard",
    alias = "protectedShards"
  preset string,
    "Network preset: twn, logos.dev, logos.test, status.prod or status.staging."
  clusterId Opt[uint16], "Cluster id that the node is running in."
  nodeKey Opt[knobs.Secret[PrivateKey]],
    "P2P node private key (64-char hex).", name = "nodekey"
  listenAddress IpAddress,
    "Listening address for LibP2P and Discv5.", default = TransportConf().address
  tcpPort Port,
    "TCP listening port (0 auto-assigns).", default = TransportConf().tcpPort
  nat NatStrategy,
    "NAT method: any, none, upnp, pmp or extip:<IP>.",
    default = NatStrategy(kind: NatAny)
  extMultiAddrs seq[string],
    "External multiaddresses to advertise.",
    name = "ext-multiaddr",
    alias = "extMultiAddrs"
  group peerManager, NodePeerManagerOptions
  dnsNameServers seq[IpAddress],
    "DNS name server IPs for DNS multiaddrs.",
    name = "dns-addrs-name-server",
    alias = "dnsAddrsNameServers"
  dns4DomainName string, "Domain name resolving to the node's public IPv4."
  circuitRelayClient bool, "Run the node as a circuit-relay client."
  relay bool, "Enable relay protocol.", default = true
  rlnRelay bool, "Enable RLN relay spam protection.", default = false
  rlnDisableValidation bool,
    "Disable RLN proof validation on received messages.", default = false
  userEntryNodes seq[string],
    "Entry node addresses (enrtree:, enr:, multiaddr).",
    name = "entry-node",
    alias = "entryNodes"
  numShardsInNetwork uint16, "Enable auto-sharding with this number of shards."
  group subscriptions, NodeSubscriptionsOptions
  autoshardingShards seq[uint16], "Explicit shard ids used by auto-sharding."
  store bool, "Enable store protocol service.", default = false
  storeNode string, "Peer multiaddress to query for storage.", name = "storenode"
  configuredStoreNodesOnly bool, "Query only configured store nodes."
  group archive, NodeArchiveOptions, "store"
  storeSyncEnabled bool, "Enable store sync protocol.", name = "store-sync"
  group storeSyncConf, NodeStoreSyncOptions, "store-sync"
  filter bool, "Enable filter protocol service.", default = true
  filterNode string, "Peer multiaddr for content filtering.", name = "filternode"
  lightpush bool, "Enable lightpush service.", default = true
  lightpushNode string, "Peer multiaddr for lightpush.", name = "lightpushnode"
  restEnabled bool, "Enable Waku REST HTTP server.", name = "rest"
  group restConf, NodeRestOptions, "rest"
  metricsEnabled bool, "Enable Prometheus metrics HTTP server.", name = "metrics-server"
  group metricsConf, NodeMetricsOptions, "metrics-server"
  enrTreeUrl string, "DNS discovery enrtree URL.", name = "dns-discovery-url"
  discv5Discovery bool, "Enable Discovery v5.", default = true
  discv5UdpPort Port,
    "Discv5 UDP listening port.", default = DiscoveryNodeConf().discv5UdpPort
  discv5EnrAutoUpdate bool, "Auto-update ENR with external IP/UDP port."
  peerExchange bool, "Enable peer exchange responder.", default = true
  peerExchangeNode string, "Peer multiaddr for peer exchange requests."
  rendezvous bool,
    "Enable rendezvous discovery server (defaults on for relay nodes without Kademlia unless set by preset).",
    default = false
  mix bool, "Enable mix protocol.", default = false
  mixKey Opt[knobs.Secret[string]], "Mix private key (64-char hex).", name = "mixkey"
  userMixNodes seq[MixNodePubInfo],
    "Mix nodes to seed pool (multiaddr:pubKey).", name = "mixnode", alias = "mixnodes"
  mixAllowAllAddresses bool, "Allow mix hops at private, loopback, or circuit addrs."
  mixKeyRotation bool, "Rotate the mix key on a timer.", default = false
  enableKadDiscovery bool, "Enable extended Kademlia discovery.", default = false
  userKadBootstrapNodes seq[string],
    "Kademlia bootstrap peer multiaddresses.",
    name = "kad-bootstrap-node",
    alias = "kadBootstrapNodes"
  kademliaRandomLookupIntervalSec uint32,
    "Seconds between random Kademlia lookups.",
    name = "kad-random-lookup-interval",
    alias = "kadRandomLookupIntervalSec",
    default = DiscoveryNodeConf().kademliaRandomLookupIntervalSec
  kademliaServiceLookupIntervalSec uint32,
    "Seconds between service Kademlia lookups.",
    name = "kad-service-lookup-interval",
    alias = "kadServiceLookupIntervalSec",
    default = DiscoveryNodeConf().kademliaServiceLookupIntervalSec
  wsEnabled bool, "Enable WebSocket transport.", name = "websocket-support"
  wsPort Port,
    "WebSocket listening port.", name = "websocket-port", default = Port(8000)
  wsSecure bool,
    "Enable secure WebSocket (WSS) transport.", name = "websocket-secure-support"
  wsKeyPath string,
    "TLS key path for secure WebSocket.", name = "websocket-secure-key-path"
  wsCertPath string,
    "TLS cert path for secure WebSocket.", name = "websocket-secure-cert-path"
  quic bool,
    "Enable QUIC transport.", name = "quic-support", default = TransportConf().quic
  quicPort Opt[Port], "QUIC UDP listening port (defaults to TCP port)."
  rateLimits seq[string],
    "Service rate limits (e.g. lightpush:100/1s).",
    name = "rate-limit",
    alias = "rateLimits"
  storagePath string,
    "Path to store local data.",
    name = "local-storage-path",
    default = DefaultStoragePath

panel NodeCliPanel(
  controls: NodeCliControls, messaging: NodeMessagingOptions, node: NodeCliOptions
):
  precedence cli > env > toml > preset > default

  laws:
    hidden {storeSyncRelayJitter}
    websocketSecureSupport ==> websocketSupport

    {reliability, anonymityLevel} --> messagingApi do:
      "the Messaging API flags require --messaging-api"

    store ?> {"store-message-*", storeMaxNumDbConnections, storeSync}
    storeSync ?> "store-sync-*"
    rest ?> "rest-*"
    metricsServer ?> "metrics-server-*"
    discv5Discovery ?> {discv5UdpPort, discv5EnrAutoUpdate}
    websocketSupport ?> websocketPort
    websocketSecureSupport ?> "websocket-secure-*"
    quicSupport ?> quicPort
    mix ?> {mixkey, mixnode, mixAllowAllAddresses, mixKeyRotation}
    enableKadDiscovery ?> "kad-*"
    rlnRelay ?> "rln-relay-*"

  surface NodeCli:
    prog "logosdeliverynode"
    speaks cli, env("logos_delivery_node", "LOGOSDELIVERYNODE"), toml(via = configFile)
    admits NodeCliControls, NodeMessagingOptions, NodeCliOptions

func nodeParentFeatureEnabled(
    parent: string, k: KernelConf
): Opt[bool] {.noSideEffect, raises: [].} =
  case parent
  of "rest":
    Opt.some(k.nodeConf.rest.isSome())
  of "metrics-server":
    Opt.some(k.nodeConf.metrics.isSome())
  else:
    kernelParentFeatureEnabled(parent, k)

static:
  for parent in NodeCliPanel.gateParents:
    doAssert nodeParentFeatureEnabled(parent, KernelConf()).isSome(),
      "unhandled NodeCliPanel gate parent: " & parent

const
  NodePresetRank = NodeCliPanel.rank("preset")
  NodeCliOptionMetas = schemaMetas(NodeCliOptions())

type CliLoadResult* = object
  kind*: KnobLoadKind
  text*: string
  conf*: LogosDeliveryConf
  warnings*: seq[string]
  logs*: seq[KnobNotice]

func toDomainLog(o: NodeLogOptions): LogConf =
  LogConf(level: o.level, format: o.format, output: o.output)

func toDomainPeerManager(o: NodePeerManagerOptions): PeerManagerConf =
  PeerManagerConf(
    maxConnections: o.maxConnections,
    relayServiceRatio: o.relayServiceRatio,
    colocationLimit: o.colocationLimit,
    relayShardedPeerManagement: o.relayShardedPeerManagement,
    peerPersistence: o.peerPersistence,
  )

func toDomainSubscriptions(o: NodeSubscriptionsOptions): SubscriptionsConf =
  SubscriptionsConf(shards: o.shards, contentTopics: o.contentTopics)

func toDomainArchive(o: NodeArchiveOptions): ArchiveConf =
  ArchiveConf(
    messageDbUrl: o.messageDbUrl,
    messageRetentionPolicy: o.messageRetentionPolicy,
    messageDbVacuum: o.messageDbVacuum,
    messageDbMigration: o.messageDbMigration,
    maxNumDbConnections: o.maxNumDbConnections,
  )

func toDomainStoreSync(o: NodeStoreSyncOptions): StoreSyncConf =
  StoreSyncConf(
    rangeSec: o.rangeSec, intervalSec: o.intervalSec, relayJitterSec: o.relayJitterSec
  )

func toDomainRest(o: NodeRestOptions): RestServerConf =
  RestServerConf(
    allowOrigin: o.allowOrigin,
    listenAddress: o.listenAddress,
    port: o.port,
    admin: o.admin,
    relayCacheCapacity: o.relayCacheCapacity,
    messagingCacheCapacity: o.messagingCacheCapacity,
  )

func toDomainMetrics(o: NodeMetricsOptions): MetricsServerConf =
  MetricsServerConf(httpAddress: o.httpAddress, httpPort: o.httpPort)

func toDomainRln(r: NodeRlnOptions): RlnConf =
  var urls = newSeqOfCap[string](r.ethClientUrls.len)
  for u in r.ethClientUrls:
    urls.add(string(u))
  RlnConf(
    userMessageLimit: r.userMessageLimit,
    credPath: r.credPath,
    credPassword: r.credPassword.reveal(),
    credIndex: r.credIndex,
    ethClientUrls: urls,
  )

func toDomainMessaging(o: NodeMessagingOptions): MessagingConf =
  var m = MessagingConf()
  m.reliability = o.reliability
  m.anonymityLevel = o.anonymityLevel
  return m

func resolveRestServer(
    restEnabled: bool, restConf: RestServerConf
): Result[Opt[RestServerConf], string] =
  if not restEnabled:
    return ok(Opt.none(RestServerConf))
  if restConf.relayCacheCapacity == 0'u32:
    return err("restServer.relayCacheCapacity must be at least 1")
  if restConf.messagingCacheCapacity == 0'u32:
    return err("restServer.messagingCacheCapacity must be at least 1")
  return ok(Opt.some(restConf))

func isKubernetesPortProto(seg: string): bool =
  let uIdx = seg.find('_')
  if uIdx <= 0:
    return false
  let portPart = seg[0 ..< uIdx]
  if not portPart.allCharsInSet({'0' .. '9'}):
    return false
  var portNum = 0
  for ch in portPart:
    portNum = portNum * 10 + (ord(ch) - ord('0'))
    if portNum > 65535:
      return false
  if portNum == 0:
    return false
  let proto = seg[uIdx + 1 .. ^1]
  return
    proto in [
      "TCP", "TCP_PROTO", "TCP_PORT", "TCP_ADDR", "UDP", "UDP_PROTO", "UDP_PORT",
      "UDP_ADDR", "SCTP", "SCTP_PROTO", "SCTP_PORT", "SCTP_ADDR",
    ]

func isKubernetesServiceEnv*(envKey, prefix: string): bool =
  ## Matches Kubernetes service-discovery env vars (`*_SERVICE_HOST`, `*_PORT_*_TCP*`).
  let normKey =
    when defined(windows):
      envKey.toUpperAscii()
    else:
      envKey
  let pfx = prefix.toUpperAscii().replace("-", "_") & "_"
  if not normKey.startsWith(pfx):
    return false
  let tail = normKey[pfx.len .. ^1]
  if tail in ["SERVICE_HOST", "SERVICE_PORT", "PORT"] or tail.endsWith("_SERVICE_HOST") or
      tail.endsWith("_SERVICE_PORT") or tail.startsWith("SERVICE_PORT_") or
      "_SERVICE_PORT_" in tail:
    return true
  if tail.startsWith("PORT_") and isKubernetesPortProto(tail[5 .. ^1]):
    return true
  var pos = 0
  while true:
    let idx = tail.find("_PORT_", pos)
    if idx < 0:
      break
    if isKubernetesPortProto(tail[idx + 6 .. ^1]):
      return true
    pos = idx + 5
  return false

proc buildNodeKernelConf(
    e: NodeCliOptions, net: NetworkConf
): Result[KernelConf, string] =
  return ok(
    KernelConf(
      networkConf: net,
      protocolsConf: ProtocolsConf(
        relay: e.relay,
        lightpush: LightpushConf(enabled: e.lightpush, lightpushNode: e.lightpushNode),
        filter: FilterConf(enabled: e.filter, filterNode: e.filterNode),
        store: StoreConf(
          enabled: e.store,
          configuredStoreNodesOnly: e.configuredStoreNodesOnly,
          sync:
            if e.store and e.storeSyncEnabled:
              Opt.some(e.storeSyncConf.toDomainStoreSync())
            else:
              Opt.none(StoreSyncConf),
          storeNode: e.storeNode,
        ),
        mix: MixConf(
          enabled: e.mix,
          mixKey:
            if e.mixKey.isSome():
              Opt.some(e.mixKey.get().reveal())
            else:
              Opt.none(string),
          allowAllAddresses: e.mixAllowAllAddresses,
        ),
      ),
      nodeConf: NodeConf(
        nodeKey:
          if e.nodeKey.isSome():
            Opt.some(e.nodeKey.get().reveal())
          else:
            Opt.none(PrivateKey),
        transport: TransportConf(
          address: e.listenAddress,
          tcpPort: e.tcpPort,
          quic: e.quic,
          quicPort: e.quicPort,
          websocket: ?resolveWebSocket(
            e.wsEnabled, e.wsSecure, e.wsPort, e.wsKeyPath, e.wsCertPath
          ),
          nat: e.nat,
          extMultiAddrs: e.extMultiAddrs,
          dns4DomainName: e.dns4DomainName,
          dnsNameServers: e.dnsNameServers,
          circuitRelayClient: e.circuitRelayClient,
        ),
        peerManager: e.peerManager.toDomainPeerManager(),
        subscriptions: e.subscriptions.toDomainSubscriptions(),
        archive: e.archive.toDomainArchive(),
        rateLimits: e.rateLimits,
        discovery: DiscoveryNodeConf(
          discv5UdpPort: e.discv5UdpPort,
          enrTreeUrl: e.enrTreeUrl,
          discv5EnrAutoUpdate: e.discv5EnrAutoUpdate,
          kademliaInPlugin: false,
          kademliaRandomLookupIntervalSec: e.kademliaRandomLookupIntervalSec,
          kademliaServiceLookupIntervalSec: e.kademliaServiceLookupIntervalSec,
          peerExchange: e.peerExchange,
          peerExchangeNode: e.peerExchangeNode,
        ),
        rln: e.rln.toDomainRln(),
        storagePath: e.storagePath,
        rest: ?resolveRestServer(e.restEnabled, e.restConf.toDomainRest()),
        metrics:
          if e.metricsEnabled:
            Opt.some(e.metricsConf.toDomainMetrics())
          else:
            Opt.none(MetricsServerConf),
        log: e.log.toDomainLog(),
      ),
    )
  )

proc lowerNodeCliSession*(
    session: KnobSession[NodeCliPanelState]
): Result[
    tuple[conf: LogosDeliveryConf, warnings: seq[string], logs: seq[KnobNotice]], string
] {.gcsafe, raises: [].} =
  ## Expands presets via `resolveExpanded` and lowers to `LogosDeliveryConf`.
  var cur = session
  # Check provenance for `--reliability=false` since `-->` only fires on true.
  if not cur.state.controls.messagingApi and cur.provenance.hasKey("reliability"):
    return err("the Messaging API flags require --messaging-api")

  # Snapshot the preset once before fixpoint passes to prevent self-hijack or races.
  let userClusterId =
    if cur.provenance.hasKey("cluster-id") and
        outranks(
          NodeCliPanel.precedence,
          cur.provenance.getOrDefault("cluster-id"),
          NodePresetRank,
        ):
      cur.state.node.clusterId
    else:
      Opt.none(uint16)
  let p = ?lookupEffectivePreset(cur.state.node.preset, userClusterId)
  var logs: seq[KnobNotice]
  if p.twnDeprecatedClusterId:
    logs.addLog(
      KnobNoticeLevel.knWarn,
      "TWN - The Waku Network configuration will not be applied when `--cluster-id=1` is passed in future releases. Use `--preset=twn` instead.",
    )
  let explicitRlnOff =
    cur.provenance.hasKey("rln-relay") and not cur.state.node.rlnRelay and
    outranks(
      NodeCliPanel.precedence, cur.provenance.getOrDefault("rln-relay"), NodePresetRank
    )

  let presetExp = proc(
      s: KnobSession[NodeCliPanelState]
  ): Result[Opt[KnobOverlay], string] {.gcsafe, raises: [].} =
    if not p.hasPreset:
      let defKad = s.deferredVal("kad-bootstrap-node")
      let hasDefKad = defKad.isSome() and defKad.get().items.len > 0
      if s.state.node.userKadBootstrapNodes.len > 0 or hasDefKad:
        return ok(
          Opt.some(
            KnobOverlay(
              rank: NodePresetRank,
              name: "preset",
              entries: @[knobEntry("enable-kad-discovery", true)],
            )
          )
        )
      return ok(Opt.none(KnobOverlay))
    let defContract = s.deferredVal("rln-relay-eth-contract-address")
    let userContract =
      if defContract.isSome() and defContract.get().items.len > 0:
        defContract.get().items[0].raw
      elif s.provenance.hasKey("rln-relay-eth-contract-address") and
        outranks(
          NodeCliPanel.precedence,
          s.provenance.getOrDefault("rln-relay-eth-contract-address"),
          NodePresetRank,
        ):
        s.state.node.rlnEthContractAddress
      else:
        ""
    let defChainId = s.deferredVal("rln-relay-chain-id")
    let userChainId =
      if defChainId.isSome() and defChainId.get().items.len > 0:
        parseKnobScalar(uint64, defChainId.get().items[0]).valueOr(0'u64)
      elif s.provenance.hasKey("rln-relay-chain-id") and
        outranks(
          NodeCliPanel.precedence,
          s.provenance.getOrDefault("rln-relay-chain-id"),
          NodePresetRank,
        ):
        s.state.node.rlnChainId
      else:
        0'u64
    return ok(
      Opt.some(
        buildPresetOverlay(
          NodePresetRank, s.state.node.relay, explicitRlnOff, userContract, userChainId,
          p.net,
        )
      )
    )

  ?resolveExpanded(
    NodeCliPanel,
    cur,
    [expander[NodeCliPanelState](NodePresetRank, "preset", presetExp)],
    validate = true,
  )
  var net = p.net
  let e = cur.state.node
  if p.hasPreset:
    collectPresetOverrideLogs(
      e.rln.userMessageLimit, e.maxMessageSize, e.autoshardingShards,
      e.numShardsInNetwork, net, e.relay, explicitRlnOff, logs,
    )
  for n in cur.notices:
    if n.kind != KnobNoticeKind.nkGateIgnored:
      logs.add(n)

  ?finalizeNetworkConf(
    net,
    NetworkFinalizeInput(
      clusterId: e.clusterId,
      autoshardingShards: e.autoshardingShards,
      numShardsInNetwork: e.numShardsInNetwork,
      maxMessageSize: e.maxMessageSize,
      protectedShards: e.protectedShards,
      extraListenShards: @[],
      userEntryNodes: e.userEntryNodes,
      userKadBootstrapNodes: e.userKadBootstrapNodes,
      enableKadDiscovery: e.enableKadDiscovery,
      hasEnableKadDiscovery: cur.provenance.hasKey("enable-kad-discovery"),
      pluginKadDiscovery: false,
      rendezvous: e.rendezvous,
      hasRendezvous: cur.provenance.hasKey("rendezvous"),
      discv5Discovery: e.discv5Discovery,
      relayOn: e.relay,
      rlnRelay: e.rlnRelay,
      hasRlnRelay: cur.provenance.hasKey("rln-relay"),
      rlnEthContractAddress: e.rlnEthContractAddress,
      rlnChainId: e.rlnChainId,
      rlnEpochSizeSec: e.rlnEpochSizeSec,
      rlnDisableValidation: e.rlnDisableValidation,
      hasRlnDisableValidation: cur.provenance.hasKey("rln-disable-validation"),
      mixKeyRotation: e.mixKeyRotation,
      hasMixKeyRotation:
        cur.provenance.hasKey("mix-key-rotation") and
        cur.deferredVal("mix-key-rotation").isNone(),
      userMixNodes: e.userMixNodes,
      mixRlnIdentifierHex: DefaultMixRlnIdentifierHex,
      mixRlnMetadataTopic: "",
      hasPreset: p.hasPreset,
      presetHadKad: p.presetHadKad,
    ),
  )
  let kConf = ?buildNodeKernelConf(e, net)
  let warnings = ignoredGateWarnings(
    NodeCliPanel,
    cur,
    NodeCliOptionMetas,
    NodePresetRank,
    kConf,
    e.userMixNodes.len,
    parentCheck = nodeParentFeatureEnabled,
  )
  for msg in warnings:
    logs.addLog(KnobNoticeLevel.knWarn, "Configuration flag ignored", msg)
  let conf = LogosDeliveryConf(
    kernelConf: kConf,
    messagingConf:
      if cur.state.controls.messagingApi:
        Opt.some(cur.state.messaging.toDomainMessaging())
      else:
        Opt.none(MessagingConf),
  )
  return ok((conf: conf, warnings: warnings, logs: logs))

proc loadNodeCliToml*(
    path: string, ephemeralPorts = false
): Result[NodeCliOptions, string] =
  var base = NodeCliOptions()
  if ephemeralPorts:
    base.tcpPort = Port(0)
    base.discv5UdpPort = Port(0)
    base.wsPort = Port(0)
  return base.loadToml(path)

proc resolveNodeCliOptions*(
    opts: NodeCliOptions, logWarnings = false
): Result[tuple[conf: KernelConf, warnings: seq[string], logs: seq[KnobNotice]], string] =
  let baseState = NodeCliPanelState()
  let curState = NodeCliPanelState(node: opts)
  var sess = ?initNodeCliPanelSession(baseState, validate = false)
  let ov = diffOverlay(krCli, curState, baseState)
  if ov.entries.len > 0:
    ?sess.apply(ov, validate = false)
  let migrationVal = opts.archive.messageDbMigration
  sess.updatePriv(
    proc(st: var NodeCliPanelState) {.gcsafe, raises: [].} =
      st.node.archive.messageDbMigration = migrationVal
  )
  let lowered = ?lowerNodeCliSession(sess)
  if logWarnings:
    logConfEntries(lowered.logs)
  return
    ok((conf: lowered.conf.kernelConf, warnings: lowered.warnings, logs: lowered.logs))

proc loadNodeConf*(
    args: openArray[string] = commandLineParams(),
    readEnv = true,
    version = "",
    defaultPreset = "",
    logWarnings = false,
): Result[CliLoadResult, string] =
  ## Loads `logosdeliverynode` config via the independent `NodeCliPanel` frontend.
  let loaded = ?loadNodeCli(
    args,
    readEnv = readEnv,
    version = (if version.len > 0: version else: "n/a"),
    validate = true,
  )
  if loaded.kind != KnobLoadKind.klLoaded:
    return ok(CliLoadResult(kind: loaded.kind, text: loaded.text))

  var sess = loaded.session
  if defaultPreset.len > 0 and sess.state.node.preset.len == 0 and
      sess.state.node.clusterId.isNone():
    ?sess.apply(
      KnobOverlay(rank: krDefault, entries: @[knobEntry("preset", defaultPreset)]),
      validate = false,
    )

  let resolved = lowerNodeCliSession(sess).valueOr:
    if error == "the Messaging API flags require --messaging-api":
      return err(error)
    return err("invalid kernel config: " & error)
  var logs: seq[KnobNotice]
  for entry in resolved.logs:
    if entry.kind == KnobNoticeKind.nkUnknownEnv:
      var isK8s = false
      for pfx in NodeCliSurface.envPrefixes:
        if isKubernetesServiceEnv(entry.key, pfx):
          isK8s = true
          break
      if isK8s:
        continue
    logs.add(entry)
  if logWarnings:
    logConfEntries(logs)
  return ok(
    CliLoadResult(
      kind: KnobLoadKind.klLoaded,
      conf: resolved.conf,
      warnings: resolved.warnings,
      logs: logs,
    )
  )

{.pop.}
