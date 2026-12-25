## Library FFI JSON configuration frontend.
## Lowers `LibraryPanel` directly into pure `LogosDeliveryConf` domain structs.

{.push raises: [].}

import std/strutils, knobs, knobs/expand, results
import
  logos_delivery/api/conf/[logos_delivery_conf, modes],
  logos_delivery/conf/[messaging_conf, preset_resolve],
  logos_delivery/waku/persistency/persistency

export
  logos_delivery_conf, modes, preset_resolve, KnobMeta, KnobNotice, KnobNoticeLevel,
  logConfEntries, secret, reveal, EthRpcUrl

knobs LibraryControls:
  mode Opt[LogosDeliveryMode], "Protocol mode for Messaging API: Core or Edge."
  messagingApi bool, "Mount the Messaging API (false runs kernel only).", default = true

knobs LibraryRateLimitOptions:
  enabled bool, "Enable Messaging API client-side send rate limiting."
  epochPeriodSec uint64,
    "Messaging API rate-limit epoch period in seconds.",
    name = "epoch-sec",
    alias = "rateLimitEpochPeriodSec",
    default = DefaultEpochPeriodSec
  messagesPerEpoch uint64,
    "Maximum messages allowed per rate-limit epoch.", default = DefaultMessagesPerEpoch
  approachedThresholdPercent uint64,
    "Percentage of rate limit at which approached events emit.",
    default = DefaultApproachedThresholdPercent

knobs LibraryMessagingOptions:
  reliability bool,
    "Confirm each send against a Store node.",
    alias = "reliabilityEnabled",
    default = DefaultReliability
  anonymityLevel AnonymityLevel,
    "Sender anonymity level: None, Preferred or Required.",
    default = DefaultAnonymityLevel
  group rateLimit, LibraryRateLimitOptions, "rate-limit"
  backfill bool,
    "Enable store catch-up of missed messages after start.",
    name = "backfill-enabled",
    default = true
  backfillRequestTimeoutSec int64,
    "Timeout in seconds for each backfill store request.",
    name = "backfill-request-timeout-seconds",
    default = 10'i64

knobs LibraryLogOptions:
  level LogLevel,
    "Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.",
    default = LogLevel.INFO
  format LogFormat, "Specifies log format: TEXT or JSON.", default = LogFormat.TEXT
  output string,
    "Where logs are written: stdout, stderr or a file path (empty keeps current)."

knobs LibraryPeerManagerOptions:
  maxConnections int,
    "Maximum allowed number of libp2p connections.",
    default = PeerManagerConf().maxConnections
  relayServiceRatio RelayServiceRatio,
    "Percentage ratio of relay peers to service peers.",
    default = RelayServiceRatio(PeerManagerConf().relayServiceRatio)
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

knobs LibrarySubscriptionsOptions:
  shards seq[uint16], "Shard indices to subscribe to.", name = "shard", alias = "shards"
  contentTopics seq[string],
    "Default content topics to subscribe to.",
    name = "content-topic",
    alias = "contentTopics"

knobs LibraryArchiveOptions:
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

knobs LibraryStoreSyncOptions:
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

knobs LibraryRlnOptions:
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

knobs LibraryOptions:
  group log, LibraryLogOptions, "log"
  group rln, LibraryRlnOptions, "rln-relay"
  rlnEthContractAddress string,
    "RLN membership contract address.", name = "rln-relay-eth-contract-address"
  rlnChainId uint64,
    "Chain ID of the RLN membership contract.", name = "rln-relay-chain-id"
  rlnEpochSizeSec Opt[uint64],
    "RLN epoch size in seconds.",
    name = "rln-relay-epoch-sec",
    alias = "rlnEpochSizeSec"
  maxMessageSize MaxMsgSize,
    "Max message size (e.g. 150KiB or bytes integer).",
    name = "max-msg-size",
    alias = "maxMessageSize"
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
    "TCP listening port (0 auto-assigns an ephemeral port).",
    default = TransportConf().tcpPort
  nat NatStrategy,
    "NAT method: any, none, upnp, pmp or extip:<IP>.",
    default = NatStrategy(kind: NatAny)
  extMultiAddrs seq[string],
    "External multiaddresses to advertise.",
    name = "ext-multiaddr",
    alias = "extMultiAddrs"
  group peerManager, LibraryPeerManagerOptions
  dnsNameServers seq[IpAddress],
    "DNS name server IPs for DNS multiaddrs.",
    name = "dns-addrs-name-server",
    alias = "dnsAddrsNameServers"
  dns4DomainName string, "Domain name resolving to the node's public IPv4."
  circuitRelayClient bool, "Run the node as a circuit-relay client."
  relay bool, "Enable relay protocol (overridden by mode unless set).", default = true
  rlnRelay bool,
    "Enable RLN relay spam protection (overridden by preset unless set).",
    default = false
  rlnDisableValidation bool,
    "Disable RLN proof validation on received messages (overridden by preset unless set).",
    default = false
  userEntryNodes seq[string],
    "Entry node addresses (enrtree:, enr:, multiaddr).",
    name = "entry-node",
    alias = "entryNodes"
  numShardsInNetwork uint16, "Enable auto-sharding with this number of shards."
  group subscriptions, LibrarySubscriptionsOptions
  autoshardingShards seq[uint16], "Explicit shard ids used by auto-sharding."
  extraListenShards seq[uint16],
    "Deprecated: extra shards during migration.",
    name = "extra-listen-shard",
    alias = "extraListenShards"
  store bool, "Enable store protocol service.", default = false
  storeNode string, "Peer multiaddress to query for storage.", name = "storenode"
  configuredStoreNodesOnly bool, "Query only configured store nodes."
  group archive, LibraryArchiveOptions, "store"
  storeSyncEnabled bool, "Enable store sync protocol.", name = "store-sync"
  group storeSyncConf, LibraryStoreSyncOptions, "store-sync"
  filter bool,
    "Enable filter protocol service (overridden by mode unless set).", default = true
  filterNode string, "Peer multiaddr for content filtering.", name = "filternode"
  lightpush bool,
    "Enable lightpush service (overridden by mode unless set).", default = true
  lightpushNode string, "Peer multiaddr for lightpush.", name = "lightpushnode"
  enrTreeUrl string, "DNS discovery enrtree URL.", name = "dns-discovery-url"
  discv5Discovery bool,
    "Enable Discovery v5 (overridden by preset or mode unless set).", default = true
  discv5UdpPort Port,
    "Discv5 UDP port (0 auto-assigns an ephemeral port).",
    default = DiscoveryNodeConf().discv5UdpPort
  discv5EnrAutoUpdate bool, "Auto-update ENR with external IP/UDP port."
  peerExchange bool,
    "Enable peer exchange responder (overridden by mode unless set).", default = true
  peerExchangeNode string, "Peer multiaddr for peer exchange requests."
  rendezvous bool,
    "Enable rendezvous discovery server (defaults on for relay nodes without Kademlia unless set by preset).",
    default = false
  mix bool, "Enable mix protocol (overridden by preset unless set).", default = false
  mixKey Opt[knobs.Secret[string]], "Mix private key (64-char hex).", name = "mixkey"
  userMixNodes seq[MixNodePubInfo],
    "Mix nodes to seed pool (multiaddr:pubKey).", name = "mixnode", alias = "mixnodes"
  mixAllowAllAddresses bool, "Allow mix hops at private, loopback, or circuit addrs."
  mixKeyRotation bool,
    "Rotate the mix key on a timer (overridden by preset unless set).", default = false
  mixRlnRegistryId string, "Shared RLN registry id for mix per-hop proofs."
  mixRlnIdentifierHex string,
    "Mix application RLN identifier (32-byte hex).",
    default = DefaultMixRlnIdentifierHex
  mixRlnMetadataTopic string, "Content topic for mix proof metadata."
  enableKadDiscovery bool,
    "Enable extended Kademlia discovery (overridden by preset unless set).",
    default = false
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
  pluginKadDiscovery bool,
    "Run Kademlia discovery via a host-registered plugin.", default = false
  wsEnabled bool, "Enable WebSocket transport.", name = "websocket-support"
  wsPort Port,
    "WebSocket port (0 auto-assigns an ephemeral port).",
    name = "websocket-port",
    default = Port(8000)
  wsSecure bool,
    "Enable secure WebSocket (WSS) transport.", name = "websocket-secure-support"
  wsKeyPath string,
    "TLS key path for secure WebSocket.", name = "websocket-secure-key-path"
  wsCertPath string,
    "TLS cert path for secure WebSocket.", name = "websocket-secure-cert-path"
  quic bool,
    "Enable QUIC transport.", name = "quic-support", default = TransportConf().quic
  quicPort Opt[Port], "QUIC UDP listening port (defaults to TCP port)."
  rateLimits seq[RateLimitSetting],
    "Service rate limits (e.g. lightpush:100/1s or JSON object).",
    name = "rate-limit",
    alias = "rateLimits"
  storagePath string,
    "Path to store local data.",
    name = "local-storage-path",
    default = DefaultStoragePath

panel LibraryPanel(
  controls: LibraryControls, messaging: LibraryMessagingOptions, lib: LibraryOptions
):
  precedence json > preset > mode > default

  laws:
    hidden {storeSyncRelayJitter}

    removed configFile:
      "$key is only for the command line: put its keys in this JSON"
    removed messagingOverrides:
      "the config is flat; '$key' is gone -- put its fields at the top level"
    removed kernelConf:
      "the config is flat; '$key' is gone -- put its fields at the top level, and set 'messaging-api' to false for a kernel-only node"

    websocketSecureSupport ==> websocketSupport

    store ?> {"store-message-*", storeMaxNumDbConnections, storeSync}
    storeSync ?> "store-sync-*"
    discv5Discovery ?> {discv5UdpPort, discv5EnrAutoUpdate}
    websocketSupport ?> websocketPort
    websocketSecureSupport ?> "websocket-secure-*"
    quicSupport ?> quicPort
    mix ?> {mixkey, mixnode, mixAllowAllAddresses, mixKeyRotation}
    enableKadDiscovery ?> {"kad-*", pluginKadDiscovery}
    rlnRelay ?> "rln-relay-*"

  surface FfiMessaging:
    speaks json
    admits mode, messagingApi, LibraryMessagingOptions, LibraryOptions
    requires mode:
      "mode is required (expected 'Core' or 'Edge'; set 'messaging-api' to false for a kernel-only node)"
    defaults tcpPort = 0, discv5UdpPort = 0, websocketPort = 0

  surface FfiKernel:
    speaks json
    admits messagingApi, LibraryOptions
    forbids mode:
      "a kernel-only config (messaging-api: false) takes no mode"
    forbids LibraryMessagingOptions:
      "these options need messaging-api: $key"
    defaults messagingApi = false
    describe tcpPort:
      "TCP listening port (0 auto-assigns an ephemeral port; defaults to 60000 for kernel-only)."
    describe discv5UdpPort:
      "Discv5 UDP port (0 auto-assigns an ephemeral port; defaults to 9000 for kernel-only)."
    describe websocketPort:
      "WebSocket port (0 auto-assigns an ephemeral port; defaults to 8000 for kernel-only)."

static:
  for parent in LibraryPanel.gateParents:
    doAssert kernelParentFeatureEnabled(parent, KernelConf()).isSome(),
      "unhandled LibraryPanel gate parent: " & parent

const
  LibPresetRank = LibraryPanel.rank("preset")
  LibModeRank = LibraryPanel.rank("mode")
  LibraryOptionMetas = schemaMetas(LibraryOptions())

func toDomainLog(o: LibraryLogOptions): LogConf =
  LogConf(level: o.level, format: o.format, output: o.output)

func toDomainPeerManager(o: LibraryPeerManagerOptions): PeerManagerConf =
  PeerManagerConf(
    maxConnections: o.maxConnections,
    relayServiceRatio: string(o.relayServiceRatio),
    colocationLimit: o.colocationLimit,
    relayShardedPeerManagement: o.relayShardedPeerManagement,
    peerPersistence: o.peerPersistence,
  )

func toDomainSubscriptions(o: LibrarySubscriptionsOptions): SubscriptionsConf =
  SubscriptionsConf(shards: o.shards, contentTopics: o.contentTopics)

func toDomainArchive(o: LibraryArchiveOptions): ArchiveConf =
  ArchiveConf(
    messageDbUrl: o.messageDbUrl,
    messageRetentionPolicy: o.messageRetentionPolicy,
    messageDbVacuum: o.messageDbVacuum,
    messageDbMigration: o.messageDbMigration,
    maxNumDbConnections: o.maxNumDbConnections,
  )

func toDomainStoreSync(o: LibraryStoreSyncOptions): StoreSyncConf =
  StoreSyncConf(
    rangeSec: o.rangeSec, intervalSec: o.intervalSec, relayJitterSec: o.relayJitterSec
  )

func toDomainRln(r: LibraryRlnOptions): RlnConf =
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

func toDomainMessaging(o: LibraryMessagingOptions): MessagingConf =
  MessagingConf(
    reliability: o.reliability,
    anonymityLevel: o.anonymityLevel,
    rateLimit: RateLimitConfig(
      enabled: o.rateLimit.enabled,
      epochPeriodSec: o.rateLimit.epochPeriodSec,
      messagesPerEpoch: o.rateLimit.messagesPerEpoch,
      approachedThresholdPercent: o.rateLimit.approachedThresholdPercent,
    ),
    backfill: o.backfill,
    backfillRequestTimeoutSec: o.backfillRequestTimeoutSec,
  )

func availableConfigOptions*(messagingApi = true): seq[KnobMeta] =
  ## Lists accepted keys of `parseLogosDeliveryConf` in panel order.
  if messagingApi: FfiMessagingSurface.metas else: FfiKernelSurface.metas

proc buildLibraryKernelConf(
    e: LibraryOptions, net: NetworkConf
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
          rlnRegistryId: e.mixRlnRegistryId,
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
        rateLimits: block:
          var items = newSeqOfCap[string](e.rateLimits.len)
          for item in e.rateLimits:
            items.add(string(item))
          items,
        discovery: DiscoveryNodeConf(
          discv5UdpPort: e.discv5UdpPort,
          enrTreeUrl: e.enrTreeUrl,
          discv5EnrAutoUpdate: e.discv5EnrAutoUpdate,
          kademliaInPlugin: e.pluginKadDiscovery,
          kademliaRandomLookupIntervalSec: e.kademliaRandomLookupIntervalSec,
          kademliaServiceLookupIntervalSec: e.kademliaServiceLookupIntervalSec,
          peerExchange: e.peerExchange,
          peerExchangeNode: e.peerExchangeNode,
        ),
        rln: e.rln.toDomainRln(),
        storagePath: e.storagePath,
        rest: Opt.none(RestServerConf),
        metrics: Opt.none(MetricsServerConf),
        log: e.log.toDomainLog(),
      ),
    )
  )

proc libModeExpander(
    s: KnobSession[LibraryPanelState]
): Result[Opt[KnobOverlay], string] {.gcsafe, raises: [].} =
  if s.state.controls.mode.isNone():
    return ok(Opt.none(KnobOverlay))
  return ok(
    Opt.some(
      modeOverlay(LibModeRank, "mode", protocolFlags(s.state.controls.mode.get()))
    )
  )

proc parseFfiJson*(
    jsonStr: string, validate = true
): Result[KnobSession[LibraryPanelState], string] =
  ## Routes flat RFC 8259 JSON onto `FfiMessaging` or `FfiKernel` via `messaging-api`.
  let useMessaging = ?peekJsonBool(jsonStr, "messaging-api", default = true)
  let loaded =
    if useMessaging:
      ?parseFfiMessaging(jsonStr, validate = validate)
    else:
      ?parseFfiKernel(jsonStr, validate = validate)
  return ok(loaded.session)

proc lowerLibrarySession*(
    session: KnobSession[LibraryPanelState]
): Result[
    tuple[conf: LogosDeliveryConf, warnings: seq[string], logs: seq[KnobNotice]], string
] {.gcsafe, raises: [].} =
  ## Expands preset and mode via `resolveExpanded` and lowers to `LogosDeliveryConf`.
  var cur = session
  # Snapshot the preset once before fixpoint passes to prevent self-hijack or races.
  let userClusterId =
    if cur.provenance.hasKey("cluster-id") and
        outranks(
          LibraryPanel.precedence,
          cur.provenance.getOrDefault("cluster-id"),
          LibPresetRank,
        ):
      cur.state.lib.clusterId
    else:
      Opt.none(uint16)
  let p = ?lookupEffectivePreset(cur.state.lib.preset, userClusterId)
  var logs: seq[KnobNotice]
  if p.twnDeprecatedClusterId:
    logs.addLog(
      KnobNoticeLevel.knWarn,
      "TWN - The Waku Network configuration will not be applied when `cluster-id: 1` is passed in future releases. Use `preset: \"twn\"` instead.",
    )
  let explicitRlnOff =
    cur.provenance.hasKey("rln-relay") and not cur.state.lib.rlnRelay and
    outranks(
      LibraryPanel.precedence, cur.provenance.getOrDefault("rln-relay"), LibPresetRank
    )

  let presetExp = proc(
      s: KnobSession[LibraryPanelState]
  ): Result[Opt[KnobOverlay], string] {.gcsafe, raises: [].} =
    if not p.hasPreset:
      let defKad = s.deferredVal("kad-bootstrap-node")
      let hasDefKad = defKad.isSome() and defKad.get().items.len > 0
      if s.state.lib.userKadBootstrapNodes.len > 0 or hasDefKad:
        return ok(
          Opt.some(
            KnobOverlay(
              rank: LibPresetRank,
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
          LibraryPanel.precedence,
          s.provenance.getOrDefault("rln-relay-eth-contract-address"),
          LibPresetRank,
        ):
        s.state.lib.rlnEthContractAddress
      else:
        ""
    let defChainId = s.deferredVal("rln-relay-chain-id")
    let userChainId =
      if defChainId.isSome() and defChainId.get().items.len > 0:
        parseKnobScalar(uint64, defChainId.get().items[0]).valueOr(0'u64)
      elif s.provenance.hasKey("rln-relay-chain-id") and
        outranks(
          LibraryPanel.precedence,
          s.provenance.getOrDefault("rln-relay-chain-id"),
          LibPresetRank,
        ):
        s.state.lib.rlnChainId
      else:
        0'u64
    let relayOn =
      if s.provenance.hasKey("relay"):
        s.state.lib.relay
      elif s.state.controls.mode.isSome():
        protocolFlags(s.state.controls.mode.get()).relay.get(s.state.lib.relay)
      else:
        s.state.lib.relay
    return ok(
      Opt.some(
        buildPresetOverlay(
          LibPresetRank, relayOn, explicitRlnOff, userContract, userChainId, p.net
        )
      )
    )

  ?resolveExpanded(
    LibraryPanel,
    cur,
    [
      expander[LibraryPanelState](LibPresetRank, "preset", presetExp),
      expander[LibraryPanelState](LibModeRank, "mode", libModeExpander),
    ],
    validate = true,
  )
  var net = p.net
  let e = cur.state.lib
  if p.hasPreset:
    collectPresetOverrideLogs(
      e.rln.userMessageLimit,
      string(e.maxMessageSize),
      e.autoshardingShards,
      e.numShardsInNetwork,
      net,
      e.relay,
      explicitRlnOff,
      logs,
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
      maxMessageSize: string(e.maxMessageSize),
      protectedShards: e.protectedShards,
      extraListenShards: e.extraListenShards,
      userEntryNodes: e.userEntryNodes,
      userKadBootstrapNodes: e.userKadBootstrapNodes,
      enableKadDiscovery: e.enableKadDiscovery,
      hasEnableKadDiscovery: cur.provenance.hasKey("enable-kad-discovery"),
      pluginKadDiscovery: e.pluginKadDiscovery,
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
      mixRlnIdentifierHex: e.mixRlnIdentifierHex,
      mixRlnMetadataTopic: e.mixRlnMetadataTopic,
      hasPreset: p.hasPreset,
      presetHadKad: p.presetHadKad,
    ),
  )
  let kConf = ?buildLibraryKernelConf(e, net)
  let warnings = ignoredGateWarnings(
    LibraryPanel, cur, LibraryOptionMetas, LibPresetRank, kConf, e.userMixNodes.len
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

proc resolveLibraryOptions*(
    opts: LibraryOptions, mode = Opt.none(LogosDeliveryMode), logWarnings = false
): Result[tuple[conf: KernelConf, warnings: seq[string], logs: seq[KnobNotice]], string] =
  let baseState = LibraryPanelState(controls: LibraryControls(mode: mode))
  let curState = LibraryPanelState(controls: LibraryControls(mode: mode), lib: opts)
  var sess = ?initLibraryPanelSession(baseState, validate = false)
  let ov = diffOverlay(krJson, curState, baseState)
  if ov.entries.len > 0:
    ?sess.apply(ov, validate = false)
  let migrationVal = opts.archive.messageDbMigration
  sess.updatePriv(
    proc(st: var LibraryPanelState) {.gcsafe, raises: [].} =
      st.lib.archive.messageDbMigration = migrationVal
  )
  let lowered = ?lowerLibrarySession(sess)
  if logWarnings:
    logConfEntries(lowered.logs)
  return
    ok((conf: lowered.conf.kernelConf, warnings: lowered.warnings, logs: lowered.logs))

proc parseLogosDeliveryConfWithWarnings*(
    jsonStr: string, logWarnings = false
): Result[
    tuple[conf: LogosDeliveryConf, warnings: seq[string], logs: seq[KnobNotice]], string
] =
  ## Parses flat JSON via `LibraryPanel` (`FfiMessaging` or `FfiKernel`).
  let session = ?parseFfiJson(jsonStr, validate = true)
  let lowered = ?lowerLibrarySession(session)
  if logWarnings:
    logConfEntries(lowered.logs)
  return ok(lowered)

proc parseLogosDeliveryConf*(
    jsonStr: string, logWarnings = false
): Result[LogosDeliveryConf, string] =
  ## Parses flat JSON into `LogosDeliveryConf` and optionally logs warnings.
  return
    ok((?parseLogosDeliveryConfWithWarnings(jsonStr, logWarnings = logWarnings)).conf)

{.pop.}
