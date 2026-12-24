## Kernel draft schema, executable Logos Delivery constitution, and resolution.

{.push raises: [].}

import std/[net, sets, strutils, tables], chronicles, results, stint
import
  logos_delivery/api/conf/modes,
  logos_delivery/conf/[conf_ontology, kernel_conf, messaging_conf, value_parsers],
  logos_delivery/conf/network/network_conf,
  logos_delivery/waku/common/utils/parse_size_units,
  logos_delivery/waku/factory/preset_registry,
  logos_delivery/waku/persistency/persistency

export conf_ontology, modes, kernel_conf, messaging_conf, value_parsers

logScope:
  topics = "waku conf"

const
  NodeEnvvarPrefix* = "logos_delivery_node"
  DefaultRestAddress = static parseIpAddress("127.0.0.1")
  DefaultMetricsAddress = static parseIpAddress("127.0.0.1")

type
  ConfLogLevel* {.pure.} = enum
    Info
    Notice
    Warn

  ConfLogEntry* = object
    ## Structured config warning or notice emitted once logging is initialized.
    level*: ConfLogLevel
    msg*: string
    detail*: string

configType LogosDeliveryControls:
  opt configFile,
    string, "Load config from TOML (CLI > env > TOML > preset > defaults)."
  opt mode, Opt[LogosDeliveryMode], "Protocol preset for Messaging API: Core or Edge."
  opt messagingApi,
    bool, "Mount the Messaging API (false runs kernel only).", default = true

configType KernelConfDraft:
  priv ephemeralPorts, bool
  grp log, LogConf, "log"
  grp rln,
    RlnConf, "rln-relay", default = RlnConf(ethClientUrls: @[DefaultEthClientUrl])
  opt rlnEthContractAddress,
    string, "RLN membership contract address.", name = "rln-relay-eth-contract-address"
  opt rlnChainId,
    uint, "Chain ID of the RLN membership contract.", name = "rln-relay-chain-id"
  opt rlnEpochSizeSec,
    Opt[uint64],
    "RLN epoch size in seconds.",
    name = "rln-relay-epoch-sec",
    alias = "rlnEpochSizeSec"
  opt maxMessageSize,
    string,
    "Max message size (e.g. 150KiB).",
    name = "max-msg-size",
    alias = "maxMessageSize"
  opt protectedShards,
    seq[ProtectedShard],
    "Signed validation shards (shard:pubkey).",
    name = "protected-shard",
    alias = "protectedShards"
  opt preset,
    string, "Network preset: twn, logos.dev, logos.test, status.prod or status.staging."
  opt clusterId, Opt[uint16], "Cluster id that the node is running in."
  opt nodeKey, Opt[PrivateKey], "P2P node private key (64-char hex).", name = "nodekey"
  opt listenAddress,
    IpAddress,
    "Listening address for LibP2P and Discv5.",
    default = TransportConf().address
  opt tcpPort,
    Port,
    "TCP port (0 auto-assigns; 0 FFI messaging, 60000 CLI).",
    default = TransportConf().tcpPort
  opt nat,
    NatStrategy,
    "NAT method: any, none, upnp, pmp or extip:<IP>.",
    default = NatStrategy(kind: NatAny)
  opt extMultiAddrs,
    seq[string],
    "External multiaddresses to advertise.",
    name = "ext-multiaddr",
    alias = "extMultiAddrs"
  grp peerManager, PeerManagerConf
  opt dnsNameServers,
    seq[IpAddress],
    "DNS name server IPs for DNS multiaddrs.",
    name = "dns-addrs-name-server",
    alias = "dnsAddrsNameServers"
  opt dns4DomainName, string, "Domain name resolving to the node's public IPv4."
  opt circuitRelayClient, bool, "Run the node as a circuit-relay client."
  opt relay, Opt[bool], "Enable relay protocol (defaults by mode; true on CLI)."
  opt rlnRelay, Opt[bool], "Enable RLN relay spam protection (defaults by preset)."
  opt rlnDisableValidation,
    Opt[bool], "Disable RLN proof validation on received messages."
  opt userEntryNodes,
    seq[string],
    "Entry node addresses (enrtree:, enr:, multiaddr).",
    name = "entry-node",
    alias = "entryNodes"
  opt numShardsInNetwork, uint16, "Enable auto-sharding with this number of shards."
  grp subscriptions, SubscriptionsConf
  opt autoshardingShards, seq[uint16], "Explicit shard ids used by auto-sharding."
  opt extraListenShards,
    seq[uint16],
    "Deprecated: extra shards during migration.",
    name = "extra-listen-shard",
    alias = "extraListenShards"
  opt store, Opt[bool], "Enable store protocol service."
  opt storeNode, string, "Peer multiaddress to query for storage.", name = "storenode"
  opt configuredStoreNodesOnly, bool, "Query only configured store nodes."
  grp archive, ArchiveConf, "store"
  opt storeSyncEnabled, bool, "Enable store sync protocol.", name = "store-sync"
  grp storeSyncConf, StoreSyncConf, "store-sync"
  opt filter,
    Opt[bool], "Enable filter protocol service (defaults by mode; true on CLI)."
  opt filterNode, string, "Peer multiaddr for content filtering.", name = "filternode"
  opt lightpush, Opt[bool], "Enable lightpush service (defaults by mode; true on CLI)."
  opt lightpushNode, string, "Peer multiaddr for lightpush.", name = "lightpushnode"
  opt restEnabled, bool, "Enable Waku REST HTTP server.", name = "rest"
  grp restConf,
    RestServerConf,
    "rest",
    default = RestServerConf(
      listenAddress: DefaultRestAddress,
      port: Port(8645),
      relayCacheCapacity: 50'u32,
      messagingCacheCapacity: 50'u32,
    )
  opt metricsEnabled,
    bool, "Enable Prometheus metrics HTTP server.", name = "metrics-server"
  grp metricsConf,
    MetricsServerConf,
    "metrics-server",
    default =
      MetricsServerConf(httpAddress: DefaultMetricsAddress, httpPort: Port(8008))
  opt enrTreeUrl, string, "DNS discovery enrtree URL.", name = "dns-discovery-url"
  opt discv5Discovery, Opt[bool], "Enable Discovery v5 (defaults by preset or mode)."
  opt discv5UdpPort,
    Port,
    "Discv5 UDP port (0 FFI messaging, 9000 CLI).",
    default = DiscoveryNodeConf().discv5UdpPort
  opt discv5EnrAutoUpdate, bool, "Auto-update ENR with external IP/UDP port."
  opt peerExchange, Opt[bool], "Enable peer exchange responder (defaults by mode)."
  opt peerExchangeNode, string, "Peer multiaddr for peer exchange requests."
  opt rendezvous, Opt[bool], "Enable rendezvous discovery server (defaults by preset)."
  opt mix, Opt[bool], "Enable mix protocol (defaults by preset)."
  opt mixKey, Opt[string], "Mix private key (64-char hex).", name = "mixkey"
  opt userMixNodes,
    seq[MixNodePubInfo],
    "Mix nodes to seed pool (multiaddr:pubKey).",
    name = "mixnode",
    alias = "mixnodes"
  opt mixAllowAllAddresses,
    bool, "Allow mix hops at private, loopback, or circuit addrs."
  opt mixKeyRotation, Opt[bool], "Rotate the mix key on a timer."
  opt mixRlnRegistryId, string, "Shared RLN registry id for mix per-hop proofs."
  opt mixRlnIdentifierHex,
    string,
    "Mix application RLN identifier (32-byte hex).",
    default = DefaultMixRlnIdentifierHex
  opt mixRlnMetadataTopic, string, "Content topic for mix proof metadata."
  opt enableKadDiscovery, Opt[bool], "Enable extended Kademlia discovery."
  opt userKadBootstrapNodes,
    seq[string],
    "Kademlia bootstrap peer multiaddresses.",
    name = "kad-bootstrap-node",
    alias = "kadBootstrapNodes"
  opt kademliaRandomLookupIntervalSec,
    uint32,
    "Seconds between random Kademlia lookups.",
    name = "kad-random-lookup-interval",
    alias = "kadRandomLookupIntervalSec",
    default = DiscoveryNodeConf().kademliaRandomLookupIntervalSec
  opt kademliaServiceLookupIntervalSec,
    uint32,
    "Seconds between service Kademlia lookups.",
    name = "kad-service-lookup-interval",
    alias = "kadServiceLookupIntervalSec",
    default = DiscoveryNodeConf().kademliaServiceLookupIntervalSec
  opt pluginKadDiscovery, Opt[bool], "Run Kademlia discovery via an external plugin."
  opt wsEnabled, bool, "Enable WebSocket transport.", name = "websocket-support"
  opt wsPort,
    Port,
    "WebSocket port (0 FFI messaging, 8000 CLI).",
    name = "websocket-port",
    default = Port(8000)
  opt wsSecure,
    bool, "Enable secure WebSocket (WSS) transport.", name = "websocket-secure-support"
  opt wsKeyPath,
    string, "TLS key path for secure WebSocket.", name = "websocket-secure-key-path"
  opt wsCertPath,
    string, "TLS cert path for secure WebSocket.", name = "websocket-secure-cert-path"
  opt quic,
    bool,
    "Enable QUIC transport.",
    name = "quic-support",
    default = TransportConf().quic
  opt quicPort, Opt[Port], "QUIC UDP listening port (defaults to TCP port)."
  opt rateLimits,
    seq[string],
    "Service rate limits (e.g. lightpush:100/1s).",
    name = "rate-limit",
    alias = "rateLimits"
  opt storagePath,
    string,
    "Path to store local data.",
    name = "local-storage-path",
    default = DefaultStoragePath

# Executable Logos Delivery Config Constitution (compile-time checked & wired).
configConstitution LogosDeliveryConstitution(
  LogosDeliveryControls, MessagingConf, KernelConfDraft
):
  precedence cli > env > toml > json > preset > mode > default

  rules:
    secret {
      nodekey, mixkey, rlnRelayCredPassword, rlnRelayEthClientAddress, storeMessageDbUrl
    }
    prepend {entryNode, kadBootstrapNode, mixnode}
    hidden {storeSyncRelayJitter}

    websocketSecureSupport ==> websocketSupport

    mixRlnRegistryId --> mix
    MessagingConf --> messagingApi

    store ?> {"store-message-*", storeMaxNumDbConnections, storeSync}
    storeSync ?> "store-sync-*"
    rest ?> "rest-*"
    metricsServer ?> "metrics-server-*"
    discv5Discovery ?> {discv5UdpPort, discv5EnrAutoUpdate}
    websocketSupport ?> websocketPort
    websocketSecureSupport ?> "websocket-secure-*"
    quicSupport ?> quicPort
    mix ?> {
      mixkey, mixnode, mixAllowAllAddresses, mixKeyRotation, mixRlnIdentifierHex,
      mixRlnMetadataTopic,
    }
    enableKadDiscovery ?> {"kad-*", pluginKadDiscovery}
    rlnRelay ?> "rln-relay-*"

  surfaces:
    NodeCli:
      speaks cli, env, toml
      admits configFile, messagingApi, reliability, anonymityLevel, KernelConfDraft
      defaults messagingApi = false

    FfiMessaging:
      speaks json
      requires mode
      admits mode, messagingApi, MessagingConf, KernelConfDraft
      forbids configFile
      defaults tcpPort = 0, discv5UdpPort = 0, websocketPort = 0

    FfiKernel:
      speaks json
      admits messagingApi, KernelConfDraft
      forbids mode, configFile, MessagingConf

func selectGroupMetas(
    surfaceMetas, groupMetas: openArray[OptionMeta]
): seq[OptionMeta] =
  var names = initHashSet[string]()
  for m in groupMetas:
    names.incl(m.name)
  var res = newSeqOfCap[OptionMeta](groupMetas.len)
  for m in surfaceMetas:
    if m.name in names:
      res.add(m)
  return res

const
  DefaultNodeCliControls* = LogosDeliveryControls(messagingApi: false)
  NodeCliEnvPrefixes* = ["LOGOSDELIVERYNODE", NodeEnvvarPrefix]
  KernelMetasCli = selectGroupMetas(
    LogosDeliveryConstitution.surface("FfiKernel").metas, schemaMetas(KernelConfDraft())
  )
  KernelMetasEphemeral = selectGroupMetas(
    LogosDeliveryConstitution.surface("FfiMessaging").metas,
    schemaMetas(KernelConfDraft()),
  )

func init*(T: type KernelConfDraft, ephemeralPorts = false): KernelConfDraft =
  var draft = KernelConfDraft(ephemeralPorts: ephemeralPorts)
  if ephemeralPorts:
    draft.tcpPort = Port(0)
    draft.discv5UdpPort = Port(0)
    draft.wsPort = Port(0)
  return draft

static:
  # Prove every surface default matches its runtime initializer and every
  # `requires` rule is wired to either a control flag or `KernelConf.mixRlnConf`.
  func assertSurfaceDefaults(surfaceName: string, runtimeMetas: openArray[OptionMeta]) =
    var runtimeByName = initTable[string, string]()
    for rm in runtimeMetas:
      runtimeByName[rm.name] = rm.defaultValue
    for m in LogosDeliveryConstitution.surface(surfaceName).metas:
      doAssert runtimeByName.hasKey(m.name),
        surfaceName & " missing runtime meta for '" & m.name & "'"
      doAssert m.defaultValue == runtimeByName.getOrDefault(m.name),
        surfaceName & " default drift on '" & m.name & "': constitution=" &
          m.defaultValue & " runtime=" & runtimeByName.getOrDefault(m.name)

  assertSurfaceDefaults(
    "FfiMessaging",
    schemaMetas(LogosDeliveryControls()) & schemaMetas(MessagingConf()) &
      schemaMetas(KernelConfDraft.init(ephemeralPorts = true)),
  )
  assertSurfaceDefaults(
    "FfiKernel",
    schemaMetas(LogosDeliveryControls()) &
      schemaMetas(KernelConfDraft.init(ephemeralPorts = false)),
  )
  assertSurfaceDefaults(
    "NodeCli",
    schemaMetas(DefaultNodeCliControls) & schemaMetas(MessagingConf()) &
      schemaMetas(KernelConfDraft.init(ephemeralPorts = false)),
  )
  doAssert LogosDeliveryConstitution.precedence ==
    @[
      ConfigRung.crCli, ConfigRung.crEnv, ConfigRung.crToml, ConfigRung.crJson,
      ConfigRung.crPreset, ConfigRung.crMode, ConfigRung.crDefault,
    ], "constitution precedence drifted from resolve() merge order"
  var ctrlNames = initHashSet[string]()
  for m in schemaMetas(LogosDeliveryControls()):
    ctrlNames.incl(m.name)
  for (src, dst) in LogosDeliveryConstitution.requires:
    doAssert dst in ctrlNames or (src == "mix-rln-registry-id" and dst == "mix"),
      "unwired constitution requires rule: " & src & " --> " & dst

func kernelOptionMetas*(ephemeralPorts = false): seq[OptionMeta] =
  if ephemeralPorts: KernelMetasEphemeral else: KernelMetasCli

func resolveKernelKey*(rawKey: string, allowAlias = true): Opt[string] =
  resolveOptionKey(KernelMetasCli, rawKey, allowAlias = allowAlias)

proc applyKernelOption*(
    draft: var KernelConfDraft,
    canonicalKey: string,
    val: ConfigVal,
    displayKey = "",
    errPrefix = "Invalid value for",
): Result[void, string] =
  let shown = if displayKey.len > 0: displayKey else: canonicalKey
  let isSecret = canonicalKey in LogosDeliveryConstitution.secretKeys
  if ?draft.applySchemaOption(canonicalKey, val, shown, errPrefix, isSecret = isSecret):
    return ok()
  return err("Unknown kernel option: '" & shown & "'")

proc loadKernelDraftFromToml*(
    path: string, ephemeralPorts = false
): Result[KernelConfDraft, string] =
  let metas = kernelOptionMetas(ephemeralPorts = ephemeralPorts)
  let tomlVals = ?readTomlFile(path, buildFlagSets(metas))
  var draft = KernelConfDraft.init(ephemeralPorts = ephemeralPorts)
  for m in metas:
    if tomlVals.hasKey(m.name):
      let sv = tomlVals.getOrDefault(m.name)
      ?draft.applyKernelOption(m.name, sv.val, displayKey = sv.source)
  return ok(draft)

func parentFeatureEnabled(parent: string, k: KernelConf): Opt[bool] =
  let (p, net, t) = (k.protocolsConf, k.networkConf, k.nodeConf.transport)
  case parent
  of "store":
    Opt.some(p.store.enabled)
  of "store-sync":
    Opt.some(p.store.enabled and p.store.sync.isSome())
  of "rest":
    Opt.some(k.nodeConf.rest.isSome())
  of "metrics-server":
    Opt.some(k.nodeConf.metrics.isSome())
  of "discv5-discovery":
    Opt.some(net.discovery.discv5)
  of "websocket-support":
    Opt.some(t.websocket.isSome())
  of "websocket-secure-support":
    Opt.some(t.websocket.isSome() and t.websocket.get().secureConf.isSome())
  of "quic-support":
    Opt.some(t.quic)
  of "mix":
    Opt.some(p.mix.enabled)
  of "enable-kad-discovery":
    Opt.some(net.discovery.kademlia)
  of "rln-relay":
    Opt.some(
      k.rlnEnabled().get(false) and
        (net.rln.ethContractAddress != "" or k.nodeConf.rln.credPath != "")
    )
  else:
    Opt.none(bool)

static:
  for parent in LogosDeliveryConstitution.gateParents:
    doAssert parentFeatureEnabled(parent, KernelConf()).isSome(),
      "unhandled constitution gate parent in parentFeatureEnabled: " & parent

func ignoredKernelOptionWarnings*(draft: KernelConfDraft, k: KernelConf): seq[string] =
  ## Reports options set to non-default values whose constitution gate parent is off.
  let changed = diffOptionNames(draft, KernelConfDraft.init(draft.ephemeralPorts))
  var parentIdx: Table[string, int]
  for i, p in LogosDeliveryConstitution.gateParents:
    parentIdx[p] = i
  var byParent = newSeq[seq[string]](LogosDeliveryConstitution.gateParents.len)
  for m in KernelMetasCli:
    if m.parent.len == 0 or parentFeatureEnabled(m.parent, k).get(true):
      continue
    let isSet =
      if m.name == "plugin-kad-discovery":
        draft.pluginKadDiscovery.get(false)
      elif m.name == "rln-relay-eth-client-address":
        m.name in changed and draft.rln.ethClientUrls.len > 0
      else:
        m.name in changed
    if isSet:
      byParent[parentIdx.getOrDefault(m.parent)].add(
        "--" & m.name & " is ignored: --" & m.parent & " is not enabled"
      )
  var warnings: seq[string]
  for bucket in byParent:
    warnings.add(bucket)
  if k.protocolsConf.mix.enabled and k.networkConf.mix.keyRotation and
      draft.userMixNodes.len > 0:
    warnings.add(
      "--mixnode is ignored: with mix key rotation, mix keys come from discovery only"
    )
  return warnings

func applyModeFlags(draft: var KernelConfDraft, flags: ModeProtocolFlags) =
  template fill(dst, src: untyped) =
    if dst.isNone():
      dst = src

  fill(draft.relay, flags.relay)
  fill(draft.filter, flags.filter)
  fill(draft.lightpush, flags.lightpush)
  fill(draft.store, flags.store)
  # Preset outranks mode, so leave discv5 unset when a preset is given.
  if draft.preset.strip().len == 0:
    fill(draft.discv5Discovery, flags.discv5Discovery)
  fill(draft.peerExchange, flags.peerExchange)

proc logConfEntries*(entries: openArray[ConfLogEntry]) =
  ## Emits collected configuration notices and warnings through chronicles.
  for e in entries:
    case e.level
    of ConfLogLevel.Info:
      if e.detail.len > 0:
        info "Configuration override", reason = e.msg, detail = e.detail
      else:
        info "Configuration override", reason = e.msg
    of ConfLogLevel.Notice:
      if e.detail.len > 0:
        notice "Configuration override", reason = e.msg, detail = e.detail
      else:
        notice "Configuration notice", reason = e.msg
    of ConfLogLevel.Warn:
      if e.detail.len > 0:
        warn "Configuration warning", reason = e.msg, detail = e.detail
      else:
        warn "Configuration warning", reason = e.msg

func addLog(
    logs: var seq[ConfLogEntry], level: ConfLogLevel, msg: string, detail = ""
) =
  logs.add(ConfLogEntry(level: level, msg: msg, detail: detail))

func addOverrideLog[T](
    logs: var seq[ConfLogEntry], used: Opt[T], preset: T, msg: string
) =
  if used.isSome() and used.get() != preset:
    logs.addLog(ConfLogLevel.Warn, msg, "used=" & $used.get() & " discarded=" & $preset)

proc collectPresetOverrideLogs(
    draft: KernelConfDraft, preset: NetworkConf, logs: var seq[ConfLogEntry]
) =
  logs.addOverrideLog(
    draft.clusterId, preset.clusterId,
    "Cluster id was provided alongside a network conf",
  )
  if draft.maxMessageSize != "":
    let used = parseMsgSize(draft.maxMessageSize).valueOr(preset.maxMessageSizeBytes)
    logs.addOverrideLog(
      Opt.some(used),
      preset.maxMessageSizeBytes,
      "Max Message Size was provided alongside a network conf",
    )
  if preset.sharding.kind == AutoSharding:
    if draft.autoshardingShards.len > 0:
      logs.addLog(
        ConfLogLevel.Notice,
        "Autosharding-shards replaces the network preset's shards",
        "preset=" & $preset.sharding.shards & " used=" & $draft.autoshardingShards,
      )
    elif draft.numShardsInNetwork != 0'u16:
      logs.addOverrideLog(
        Opt.some(int(draft.numShardsInNetwork)),
        preset.sharding.numShards,
        "Num Shards In Cluster overrides network conf preset",
      )
  elif draft.autoshardingShards.len > 0 or draft.numShardsInNetwork != 0'u16:
    logs.addLog(
      ConfLogLevel.Warn,
      "Sharding Conf was provided alongside a network conf",
      "used=" & $AutoSharding & " discarded=" & $preset.sharding.kind,
    )
  if draft.mix.isSome() and draft.mix.get() != preset.mix.enabled:
    logs.addLog(
      ConfLogLevel.Info,
      "Mix setting differs from the network conf, the user's setting wins",
      "used=" & $draft.mix.get() & " preset=" & $preset.mix.enabled,
    )
  logs.addOverrideLog(
    draft.discv5Discovery, preset.discovery.discv5,
    "Discv5 Discovery was provided alongside a network conf",
  )
  logs.addOverrideLog(
    draft.enableKadDiscovery, preset.discovery.kademlia,
    "Kademlia Discovery was provided alongside a network conf",
  )
  if draft.relay.get(false) and preset.rln.required:
    logs.addOverrideLog(
      draft.rln.userMessageLimit, preset.rln.userMessageLimit,
      "RLN Relay User Message Limit was provided alongside a network conf",
    )

func resolveRlnNetwork(
    draft: KernelConfDraft, preset: RlnNetworkConf, logs: var seq[ConfLogEntry]
): Result[RlnNetworkConf, string] =
  var rln = preset
  if not (draft.relay.get(false) and preset.required):
    rln = RlnNetworkConf(required: preset.required, validation: preset.validation)
    rln.enabled = draft.rlnRelay
  elif preset.ethContractAddress == "" and draft.rlnRelay == Opt.some(false):
    logs.addLog(
      ConfLogLevel.Notice,
      "RLN relay is off on this node; the network preset runs it on a host's RLN plugin",
    )
    rln.enabled = draft.rlnRelay
  else:
    rln.enabled = Opt.some(draft.rlnRelay.get(true))
    if not rln.enabled.get():
      return
        err("network preset mandates RLN relay: cannot relay with rln-relay disabled")
    if draft.rlnEthContractAddress != "" and
        draft.rlnEthContractAddress != preset.ethContractAddress:
      return err(
        "network preset mandates its RLN contract: cannot relay with a different rln-relay-eth-contract-address"
      )
    if draft.rlnChainId != 0 and draft.rlnChainId.u256 != preset.chainId:
      return err(
        "network preset mandates its RLN chain id: cannot relay with a different rln-relay-chain-id"
      )
    if draft.rlnEpochSizeSec.isSome() and
        draft.rlnEpochSizeSec.get() != preset.epochSizeSec:
      return err(
        "network preset mandates its RLN epoch size: cannot relay with a different rln-relay-epoch-sec"
      )
  # With RLN off, `checkRln` would read this flag as the network's contract.
  if draft.rlnEthContractAddress != "" and rln.enabled != Opt.some(false):
    rln.ethContractAddress = draft.rlnEthContractAddress
  if draft.rlnChainId != 0:
    rln.chainId = draft.rlnChainId.u256
  if draft.rlnEpochSizeSec.isSome():
    rln.epochSizeSec = draft.rlnEpochSizeSec.get()
  if draft.rlnDisableValidation.isSome():
    rln.validation = not draft.rlnDisableValidation.get()
  return ok(rln)

func resolveSharding(
    draft: KernelConfDraft, presetSharding: ShardingConf
): Result[ShardingConf, string] =
  if draft.autoshardingShards.len > 0:
    let shards = draft.autoshardingShards
    if draft.numShardsInNetwork != 0'u16 and draft.numShardsInNetwork.int != shards.len:
      return err(
        "autosharding-shards must hold num-shards-in-network values: " &
          $draft.numShardsInNetwork & ", got: " & $shards.len
      )
    if ShardIds.init(shards).hasDuplicates():
      return err("autosharding-shards must not repeat a shard: " & $shards)
    return ok(ShardingConf.autoSharding(shards))
  if draft.numShardsInNetwork != 0'u16:
    return ok(ShardingConf.autoSharding(numShards = draft.numShardsInNetwork))
  return ok(presetSharding)

func resolveWebSocket(draft: KernelConfDraft): Result[Opt[WebSocketConf], string] =
  ## Expects websocketSecureSupport ==> websocketSupport to be applied.
  if not draft.wsEnabled:
    return ok(Opt.none(WebSocketConf))
  if not draft.wsSecure:
    return ok(Opt.some(WebSocketConf(port: draft.wsPort)))
  if draft.wsKeyPath == "":
    return err("WebSocketSecure enabled but key path is not specified")
  if draft.wsCertPath == "":
    return err("WebSocketSecure enabled but cert path is not specified")
  return ok(
    Opt.some(
      WebSocketConf(
        port: draft.wsPort,
        secureConf: Opt.some(
          WebSocketSecureConf(keyPath: draft.wsKeyPath, certPath: draft.wsCertPath)
        ),
      )
    )
  )

func resolveRestServer(draft: KernelConfDraft): Result[Opt[RestServerConf], string] =
  if not draft.restEnabled:
    return ok(Opt.none(RestServerConf))
  # A capacity of 0 drops every message, and relay cache eviction crashes on it.
  if draft.restConf.relayCacheCapacity == 0'u32:
    return err("restServer.relayCacheCapacity must be at least 1")
  if draft.restConf.messagingCacheCapacity == 0'u32:
    return err("restServer.messagingCacheCapacity must be at least 1")
  return ok(Opt.some(draft.restConf))

proc resolveNetworkConf(
    expanded: KernelConfDraft, logs: var seq[ConfLogEntry]
): Result[NetworkConf, string] =
  var lcPreset = expanded.preset.toLowerAscii()
  if expanded.clusterId.isSome() and expanded.clusterId.get() == 1'u16:
    logs.addLog(
      ConfLogLevel.Warn,
      "TWN - The Waku Network configuration will not be applied when `--cluster-id=1` is passed in future releases. Use `--preset=twn` instead.",
    )
    lcPreset = "twn"
  let presetOpt = lookupPreset(lcPreset).valueOr:
    return err("Error determining cluster from preset: " & error)
  var net =
    if presetOpt.isSome():
      ?NetworkConf.init(presetOpt.get())
    else:
      NetworkConf(discovery: DiscoveryNetworkConf(discv5: false))
  if presetOpt.isSome():
    expanded.collectPresetOverrideLogs(net, logs)

  net.clusterId = expanded.clusterId.get(net.clusterId)
  net.sharding = ?expanded.resolveSharding(net.sharding)
  if expanded.maxMessageSize != "":
    net.maxMessageSizeBytes = parseMsgSize(expanded.maxMessageSize).valueOr:
      return err("invalid max message size: " & error)
  net.protectedShards = expanded.protectedShards
  if expanded.extraListenShards.len > 0:
    net.extraListenShards = expanded.extraListenShards

  let presetEntryNodes = net.entryNodes
  net.entryNodes = LogosDeliveryConstitution.prependWith(
    "entry-node", expanded.userEntryNodes, net.entryNodes
  )

  let presetHadKad = net.discovery.kademlia
  var kadNodes = LogosDeliveryConstitution.prependWith(
    "kad-bootstrap-node", expanded.userKadBootstrapNodes,
    net.discovery.kadBootstrapNodes,
  )
  # Without a preset, bootstrap nodes turn Kademlia on.
  net.discovery.kademlia = expanded.enableKadDiscovery.get(
    presetHadKad or (presetOpt.isNone() and kadNodes.len > 0)
  )
  if net.discovery.kademlia and expanded.pluginKadDiscovery.get(false) and
      presetOpt.isSome() and not presetHadKad:
    let staticNodes = entryStaticNodes(presetEntryNodes).valueOr:
      return
        err("could not add the preset's entry nodes to the Kademlia nodes: " & error)
    kadNodes.add(staticNodes)
  net.discovery.kadBootstrapNodes = kadNodes
  if expanded.rendezvous.isSome():
    net.discovery.rendezvous = expanded.rendezvous
  net.discovery.discv5 = expanded.discv5Discovery.get(net.discovery.discv5)
  net.rln = ?expanded.resolveRlnNetwork(net.rln, logs)
  net.mix.keyRotation = expanded.mixKeyRotation.get(net.mix.keyRotation)
  net.mix.nodes = LogosDeliveryConstitution.prependWith(
    "mixnode", expanded.userMixNodes, net.mix.nodes
  )
  net.mix.rlnIdentifierHex = expanded.mixRlnIdentifierHex
  net.mix.rlnMetadataTopic = expanded.mixRlnMetadataTopic
  return ok(net)

func buildKernelConf(e: KernelConfDraft, net: NetworkConf): Result[KernelConf, string] =
  var pm = e.peerManager
  if pm.relayServiceRatio == "":
    pm.relayServiceRatio = PeerManagerConf().relayServiceRatio
  let storeOn = e.store.get(false)
  return ok(
    KernelConf(
      networkConf: net,
      protocolsConf: ProtocolsConf(
        relay: e.relay.get(false),
        lightpush:
          LightpushConf(enabled: e.lightpush.get(false), lightpushNode: e.lightpushNode),
        filter: FilterConf(enabled: e.filter.get(false), filterNode: e.filterNode),
        store: StoreConf(
          enabled: storeOn,
          configuredStoreNodesOnly: e.configuredStoreNodesOnly,
          sync:
            if storeOn and e.storeSyncEnabled:
              Opt.some(e.storeSyncConf)
            else:
              Opt.none(StoreSyncConf),
          storeNode: e.storeNode,
        ),
        mix: MixConf(
          enabled: e.mix.get(net.mix.enabled),
          mixKey: e.mixKey,
          allowAllAddresses: e.mixAllowAllAddresses,
          rlnRegistryId: e.mixRlnRegistryId,
        ),
      ),
      nodeConf: NodeConf(
        nodeKey: e.nodeKey,
        transport: TransportConf(
          address: e.listenAddress,
          tcpPort: e.tcpPort,
          quic: e.quic,
          quicPort: e.quicPort,
          websocket: ?e.resolveWebSocket(),
          nat: e.nat,
          extMultiAddrs: e.extMultiAddrs,
          dns4DomainName: e.dns4DomainName,
          dnsNameServers: e.dnsNameServers,
          circuitRelayClient: e.circuitRelayClient,
        ),
        peerManager: pm,
        subscriptions: e.subscriptions,
        archive: e.archive,
        rateLimits: e.rateLimits,
        discovery: DiscoveryNodeConf(
          discv5UdpPort: e.discv5UdpPort,
          enrTreeUrl: e.enrTreeUrl,
          discv5EnrAutoUpdate: e.discv5EnrAutoUpdate,
          kademliaInPlugin: e.pluginKadDiscovery.get(false),
          kademliaRandomLookupIntervalSec: e.kademliaRandomLookupIntervalSec,
          kademliaServiceLookupIntervalSec: e.kademliaServiceLookupIntervalSec,
          peerExchange: e.peerExchange.get(false),
          peerExchangeNode: e.peerExchangeNode,
        ),
        rln: e.rln,
        storagePath: e.storagePath,
        rest: ?e.resolveRestServer(),
        metrics:
          if e.metricsEnabled:
            Opt.some(e.metricsConf)
          else:
            Opt.none(MetricsServerConf),
        log: e.log,
      ),
    )
  )

proc resolve*(
    draft: KernelConfDraft, mode = Opt.none(LogosDeliveryMode), logWarnings = true
): Result[
    tuple[conf: KernelConf, warnings: seq[string], logs: seq[ConfLogEntry]], string
] =
  ## Finalizes `draft` into a `KernelConf`, ignored-option warnings, and log entries.
  var expanded = draft
  LogosDeliveryConstitution.applyImplies(expanded)
  if mode.isSome():
    expanded.applyModeFlags(protocolFlags(mode.get()))
  expanded.applyModeFlags(DefaultKernelModeFlags)
  var logs: seq[ConfLogEntry]
  let net = ?resolveNetworkConf(expanded, logs)
  let conf = ?buildKernelConf(expanded, net)
  let warnings = ignoredKernelOptionWarnings(expanded, conf)
  for msg in warnings:
    logs.addLog(ConfLogLevel.Warn, "Configuration flag ignored", msg)
  if logWarnings:
    logConfEntries(logs)
  return ok((conf: conf, warnings: warnings, logs: logs))

{.pop.}
