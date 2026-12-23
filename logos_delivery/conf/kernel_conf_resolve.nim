## Resolves frontend overrides, a network preset, and a mode into `KernelConf`.

{.push raises: [].}

import std/strutils, chronicles, results, stint
import
  logos_delivery/api/conf/modes,
  logos_delivery/conf/[kernel_conf, kernel_conf_draft, kernel_options],
  logos_delivery/conf/network/network_conf,
  logos_delivery/waku/common/utils/parse_size_units,
  logos_delivery/waku/factory/preset_registry

export modes, kernel_conf, kernel_conf_draft

logScope:
  topics = "waku conf"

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

func applyModeFlags(draft: var KernelConfDraft, flags: ModeProtocolFlags) =
  ## Fills only unset protocol switches on `draft`.
  if draft.relay.isNone():
    draft.relay = flags.relay
  if draft.filter.isNone():
    draft.filter = flags.filter
  if draft.lightpush.isNone():
    draft.lightpush = flags.lightpush
  if draft.store.isNone():
    draft.store = flags.store
  if draft.preset.strip().len == 0 and draft.discv5Discovery.isNone():
    draft.discv5Discovery = flags.discv5Discovery
  if draft.peerExchange.isNone():
    draft.peerExchange = flags.peerExchange

proc logConfEntries*(entries: openArray[ConfLogEntry]) =
  ## Emits collected configuration notices and warnings through chronicles.
  for entry in entries:
    case entry.level
    of ConfLogLevel.Info:
      if entry.detail.len > 0:
        info "Configuration override", msg = entry.msg, detail = entry.detail
      else:
        info "Configuration override", msg = entry.msg
    of ConfLogLevel.Notice:
      if entry.detail.len > 0:
        notice "Configuration override", msg = entry.msg, detail = entry.detail
      else:
        notice "Configuration notice", msg = entry.msg
    of ConfLogLevel.Warn:
      if entry.detail.len > 0:
        warn "Configuration warning", msg = entry.msg, detail = entry.detail
      else:
        warn "Configuration warning", msg = entry.msg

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

func rejectPresetRlnOverrides(
    draft: KernelConfDraft, preset: RlnNetworkConf, enabled: bool
): Result[void, string] =
  if not enabled:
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
  return ok()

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
    ?draft.rejectPresetRlnOverrides(preset, rln.enabled.get())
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
  ## Secure websocket turns websocket on.
  if not (draft.wsEnabled or draft.wsSecure):
    return ok(Opt.none(WebSocketConf))
  if not draft.wsSecure:
    return ok(Opt.some(WebSocketConf(port: draft.wsPort)))
  if draft.wsKeyPath == "":
    return err("WebSocketSecure enabled but key path is not specified")
  if draft.wsCertPath == "":
    return err("WebSocketSecure enabled but cert path is not specified")
  let secureConf =
    WebSocketSecureConf(keyPath: draft.wsKeyPath, certPath: draft.wsCertPath)
  return
    ok(Opt.some(WebSocketConf(port: draft.wsPort, secureConf: Opt.some(secureConf))))

func resolveRestServer(draft: KernelConfDraft): Result[Opt[RestServerConf], string] =
  if not draft.restEnabled:
    return ok(Opt.none(RestServerConf))
  # A capacity of 0 drops every message, and relay cache eviction crashes on it.
  if draft.restConf.relayCacheCapacity == 0'u32:
    return err("restServer.relayCacheCapacity must be at least 1")
  if draft.restConf.messagingCacheCapacity == 0'u32:
    return err("restServer.messagingCacheCapacity must be at least 1")
  return ok(Opt.some(draft.restConf))

proc toNetworkPresetConf(
    preset: string, clusterId: Opt[uint16], logs: var seq[ConfLogEntry]
): Result[Opt[NetworkPresetConf], string] =
  var lcPreset = preset.toLowerAscii()
  if clusterId.isSome() and clusterId.get() == 1'u16:
    logs.addLog(
      ConfLogLevel.Warn,
      "TWN - The Waku Network configuration will not be applied when `--cluster-id=1` is passed in future releases. Use `--preset=twn` instead.",
    )
    lcPreset = "twn"
  return lookupPreset(lcPreset)

proc resolveNetworkConf(
    expanded: KernelConfDraft, logs: var seq[ConfLogEntry]
): Result[NetworkConf, string] =
  let presetOpt = toNetworkPresetConf(expanded.preset, expanded.clusterId, logs).valueOr:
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
  net.entryNodes = expanded.userEntryNodes & net.entryNodes

  let presetHadKad = net.discovery.kademlia
  var kadNodes = expanded.userKadBootstrapNodes & net.discovery.kadBootstrapNodes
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
  net.mix.nodes = expanded.userMixNodes & net.mix.nodes
  net.mix.rlnIdentifierHex = expanded.mixRlnIdentifierHex
  net.mix.rlnMetadataTopic = expanded.mixRlnMetadataTopic
  return ok(net)

func buildKernelConf(
    expanded: KernelConfDraft, net: NetworkConf
): Result[KernelConf, string] =
  var peerManager = expanded.peerManager
  if peerManager.relayServiceRatio == "":
    peerManager.relayServiceRatio = PeerManagerConf().relayServiceRatio

  let storeEnabled = expanded.store.get(false)
  return ok(
    KernelConf(
      networkConf: net,
      protocolsConf: ProtocolsConf(
        relay: expanded.relay.get(false),
        lightpush: LightpushConf(
          enabled: expanded.lightpush.get(false), lightpushNode: expanded.lightpushNode
        ),
        filter: FilterConf(
          enabled: expanded.filter.get(false), filterNode: expanded.filterNode
        ),
        store: StoreConf(
          enabled: storeEnabled,
          configuredStoreNodesOnly: expanded.configuredStoreNodesOnly,
          sync: (
            if storeEnabled and expanded.storeSyncEnabled:
              Opt.some(expanded.storeSyncConf)
            else:
              Opt.none(StoreSyncConf)
          ),
          storeNode: expanded.storeNode,
        ),
        mix: MixConf(
          enabled: expanded.mix.get(net.mix.enabled),
          mixKey: expanded.mixKey,
          allowAllAddresses: expanded.mixAllowAllAddresses,
          rlnRegistryId: expanded.mixRlnRegistryId,
        ),
      ),
      nodeConf: NodeConf(
        nodeKey: expanded.nodeKey,
        transport: TransportConf(
          address: expanded.listenAddress,
          tcpPort: expanded.tcpPort,
          quic: expanded.quic,
          quicPort: expanded.quicPort,
          websocket: ?expanded.resolveWebSocket(),
          nat: expanded.nat,
          extMultiAddrs: expanded.extMultiAddrs,
          dns4DomainName: expanded.dns4DomainName,
          dnsNameServers: expanded.dnsNameServers,
          circuitRelayClient: expanded.circuitRelayClient,
        ),
        peerManager: peerManager,
        subscriptions: expanded.subscriptions,
        archive: expanded.archive,
        rateLimits: expanded.rateLimits,
        discovery: DiscoveryNodeConf(
          discv5UdpPort: expanded.discv5UdpPort,
          enrTreeUrl: expanded.enrTreeUrl,
          discv5EnrAutoUpdate: expanded.discv5EnrAutoUpdate,
          kademliaInPlugin: expanded.pluginKadDiscovery.get(false),
          kademliaRandomLookupIntervalSec: expanded.kademliaRandomLookupIntervalSec,
          kademliaServiceLookupIntervalSec: expanded.kademliaServiceLookupIntervalSec,
          peerExchange: expanded.peerExchange.get(false),
          peerExchangeNode: expanded.peerExchangeNode,
        ),
        rln: expanded.rln,
        storagePath: expanded.storagePath,
        rest: ?expanded.resolveRestServer(),
        metrics: (
          if expanded.metricsEnabled:
            Opt.some(expanded.metricsConf)
          else:
            Opt.none(MetricsServerConf)
        ),
        log: expanded.log,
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
