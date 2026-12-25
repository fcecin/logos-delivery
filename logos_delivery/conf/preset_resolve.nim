## Pure network preset, sharding, WebSocket, and notice helpers shared across frontends.
## Holds zero frontend schemas, REST/metrics, CLI, or JSON code.

{.push raises: [].}

import std/[strutils, tables], chronicles, knobs/core, results, stint
import
  logos_delivery/api/conf/modes,
  logos_delivery/conf/[kernel_conf, value_parsers],
  logos_delivery/waku/common/utils/parse_size_units,
  logos_delivery/waku/factory/preset_registry

export core, modes, kernel_conf, value_parsers

logScope:
  topics = "waku conf"

type
  EffectivePreset* = object
    lcPreset*: string
    net*: NetworkConf
    hasPreset*: bool
    presetHadKad*: bool
    twnDeprecatedClusterId*: bool

  NetworkFinalizeInput* = object
    clusterId*: Opt[uint16]
    autoshardingShards*: seq[uint16]
    numShardsInNetwork*: uint16
    maxMessageSize*: string
    protectedShards*: seq[ProtectedShard]
    extraListenShards*: seq[uint16]
    userEntryNodes*: seq[string]
    userKadBootstrapNodes*: seq[string]
    enableKadDiscovery*: bool
    hasEnableKadDiscovery*: bool
    pluginKadDiscovery*: bool
    rendezvous*: bool
    hasRendezvous*: bool
    discv5Discovery*: bool
    relayOn*: bool
    rlnRelay*: bool
    hasRlnRelay*: bool
    rlnEthContractAddress*: string
    rlnChainId*: uint64
    rlnEpochSizeSec*: Opt[uint64]
    rlnDisableValidation*: bool
    hasRlnDisableValidation*: bool
    mixKeyRotation*: bool
    hasMixKeyRotation*: bool
    userMixNodes*: seq[MixNodePubInfo]
    mixRlnIdentifierHex*: string
    mixRlnMetadataTopic*: string
    hasPreset*: bool
    presetHadKad*: bool

proc logConfEntries*(entries: openArray[KnobNotice]) =
  ## Emits collected configuration notices and warnings through chronicles.
  for e in entries:
    case e.level
    of KnobNoticeLevel.knInfo:
      if e.detail.len > 0:
        info "Configuration override", reason = e.reason, detail = e.detail
      else:
        info "Configuration override", reason = e.reason
    of KnobNoticeLevel.knNotice:
      if e.detail.len > 0:
        notice "Configuration override", reason = e.reason, detail = e.detail
      else:
        notice "Configuration notice", reason = e.reason
    of KnobNoticeLevel.knWarn:
      if e.detail.len > 0:
        warn "Configuration warning", reason = e.reason, detail = e.detail
      else:
        warn "Configuration warning", reason = e.reason

func addLog*(
    logs: var seq[KnobNotice], level: KnobNoticeLevel, reason: string, detail = ""
) =
  logs.add(KnobNotice(level: level, reason: reason, detail: detail))

func modeOverlay*(rank: KnobRank, name: string, flags: ModeProtocolFlags): KnobOverlay =
  var entries: seq[OverlayEntry]
  template addOpt(k: string, optB: Opt[bool]) =
    if optB.isSome():
      entries.add(knobEntry(k, optB.get()))

  addOpt("relay", flags.relay)
  addOpt("filter", flags.filter)
  addOpt("lightpush", flags.lightpush)
  addOpt("store", flags.store)
  addOpt("discv5-discovery", flags.discv5Discovery)
  addOpt("peer-exchange", flags.peerExchange)
  return KnobOverlay(rank: rank, name: name, entries: entries)

proc lookupEffectivePreset*(
    preset: string, clusterId: Opt[uint16]
): Result[EffectivePreset, string] =
  var lcPreset = preset.toLowerAscii()
  var twnDep = false
  if clusterId.isSome() and clusterId.get() == 1'u16:
    twnDep = lcPreset != "twn"
    lcPreset = "twn"
  let presetOpt = lookupPreset(lcPreset).valueOr:
    return err("Error determining cluster from preset: " & error)
  if presetOpt.isSome():
    let net = ?NetworkConf.init(presetOpt.get())
    return ok(
      EffectivePreset(
        lcPreset: lcPreset,
        net: net,
        hasPreset: true,
        presetHadKad: net.discovery.kademlia,
        twnDeprecatedClusterId: twnDep,
      )
    )
  return ok(
    EffectivePreset(
      lcPreset: lcPreset,
      net: NetworkConf(discovery: DiscoveryNetworkConf(discv5: false)),
      hasPreset: false,
      presetHadKad: false,
      twnDeprecatedClusterId: twnDep,
    )
  )

func buildPresetOverlay*(
    rank: KnobRank,
    relayOn: bool,
    explicitRlnOff: bool,
    userContract: string,
    userChainId: uint64,
    net: NetworkConf,
    overlayName = "preset",
): KnobOverlay =
  var presetEntries = @[
    knobEntry(
      "cluster-id",
      net.clusterId,
      overrideMsg = "Cluster id was provided alongside a network conf",
    ),
    knobEntry(
      "discv5-discovery",
      net.discovery.discv5,
      overrideMsg = "Discv5 Discovery was provided alongside a network conf",
    ),
    knobEntry(
      "mix",
      net.mix.enabled,
      overrideLevel = KnobNoticeLevel.knInfo,
      overrideMsg = "Mix setting differs from the network conf, the user's setting wins",
    ),
    knobEntry(
      "enable-kad-discovery",
      net.discovery.kademlia,
      overrideMsg = "Kademlia Discovery was provided alongside a network conf",
    ),
  ]
  if relayOn and net.rln.required and
      not (net.rln.ethContractAddress == "" and explicitRlnOff):
    presetEntries.add(
      [
        knobEntry(
          "rln-relay",
          true,
          mandatory = true,
          mandatoryMsg =
            "network preset mandates RLN relay: cannot relay with rln-relay disabled",
        ),
        knobEntry(
          "rln-relay-eth-contract-address",
          net.rln.ethContractAddress,
          mandatory = userContract.len > 0 and net.rln.ethContractAddress.len > 0,
          mandatoryMsg =
            "network preset mandates its RLN contract: cannot relay with a different rln-relay-eth-contract-address",
        ),
        knobEntry(
          "rln-relay-epoch-sec",
          net.rln.epochSizeSec,
          mandatory = net.rln.epochSizeSec > 0'u64,
          mandatoryMsg =
            "network preset mandates its RLN epoch size: cannot relay with a different rln-relay-epoch-sec",
        ),
        knobEntry(
          "rln-relay-chain-id",
          net.rln.chainId.truncate(uint64),
          mandatory = userChainId != 0'u64 and net.rln.chainId != 0.u256,
          mandatoryMsg =
            "network preset mandates its RLN chain id: cannot relay with a different rln-relay-chain-id",
        ),
      ]
    )
  return KnobOverlay(rank: rank, name: overlayName, entries: presetEntries)

proc collectPresetOverrideLogs*(
    userMessageLimit: Opt[uint64],
    maxMessageSize: string,
    autoshardingShards: openArray[uint16],
    numShardsInNetwork: uint16,
    net: NetworkConf,
    relayOn: bool,
    explicitRlnOff: bool,
    logs: var seq[KnobNotice],
) =
  if relayOn and net.rln.required and net.rln.ethContractAddress == "" and explicitRlnOff:
    logs.addLog(
      KnobNoticeLevel.knNotice,
      "RLN relay is off on this node; the network preset runs it on a host's RLN plugin",
    )
  if relayOn and net.rln.required and userMessageLimit.isSome() and
      userMessageLimit.get() != net.rln.userMessageLimit:
    logs.addLog(
      KnobNoticeLevel.knWarn,
      "RLN Relay User Message Limit was provided alongside a network conf",
      "used=" & $userMessageLimit.get() & " discarded=" & $net.rln.userMessageLimit,
    )
  if maxMessageSize != "":
    let used = parseMsgSize(maxMessageSize).valueOr(net.maxMessageSizeBytes)
    if used != net.maxMessageSizeBytes:
      logs.addLog(
        KnobNoticeLevel.knWarn,
        "Max Message Size was provided alongside a network conf",
        "used=" & $used & " discarded=" & $net.maxMessageSizeBytes,
      )
  if net.sharding.kind == AutoSharding:
    if autoshardingShards.len > 0:
      if ShardIds.init(@autoshardingShards) != net.sharding.shards:
        logs.addLog(
          KnobNoticeLevel.knNotice,
          "Autosharding-shards replaces the network preset's shards",
          "preset=" & $net.sharding.shards & " used=" & $(@autoshardingShards),
        )
    elif numShardsInNetwork != 0'u16 and
        ShardIds.init(numShardsInNetwork.uint32) != net.sharding.shards:
      logs.addLog(
        KnobNoticeLevel.knWarn,
        "Num Shards In Cluster overrides network conf preset",
        "used=" & $numShardsInNetwork & " discarded=" & $net.sharding.numShards,
      )
  elif autoshardingShards.len > 0 or numShardsInNetwork != 0'u16:
    logs.addLog(
      KnobNoticeLevel.knWarn,
      "Sharding Conf was provided alongside a network conf",
      "used=" & $AutoSharding & " discarded=" & $net.sharding.kind,
    )

proc resolveSharding*(
    autoshardingShards: openArray[uint16],
    numShardsInNetwork: uint16,
    presetSharding: ShardingConf,
): Result[ShardingConf, string] =
  if autoshardingShards.len > 0:
    let shards = @autoshardingShards
    if numShardsInNetwork != 0'u16 and numShardsInNetwork.int != shards.len:
      return err(
        "autosharding-shards must hold num-shards-in-network values: " &
          $numShardsInNetwork & ", got: " & $shards.len
      )
    if ShardIds.init(shards).hasDuplicates():
      return err("autosharding-shards must not repeat a shard: " & $shards)
    return ok(ShardingConf.autoSharding(shards))
  if numShardsInNetwork != 0'u16:
    return ok(ShardingConf.autoSharding(numShards = numShardsInNetwork))
  return ok(presetSharding)

func resolveWebSocket*(
    wsEnabled, wsSecure: bool, wsPort: Port, wsKeyPath, wsCertPath: string
): Result[Opt[WebSocketConf], string] =
  if not wsEnabled:
    return ok(Opt.none(WebSocketConf))
  if not wsSecure:
    return ok(Opt.some(WebSocketConf(port: wsPort)))
  if wsKeyPath == "":
    return err("WebSocketSecure enabled but key path is not specified")
  if wsCertPath == "":
    return err("WebSocketSecure enabled but cert path is not specified")
  return ok(
    Opt.some(
      WebSocketConf(
        port: wsPort,
        secureConf:
          Opt.some(WebSocketSecureConf(keyPath: wsKeyPath, certPath: wsCertPath)),
      )
    )
  )

func kernelParentFeatureEnabled*(parent: string, k: KernelConf): Opt[bool] =
  ## Checks whether a shared kernel feature gate is enabled on `k`.
  let (p, net, t) = (k.protocolsConf, k.networkConf, k.nodeConf.transport)
  case parent
  of "store":
    Opt.some(p.store.enabled)
  of "store-sync":
    Opt.some(p.store.enabled and p.store.sync.isSome())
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

type ParentEnabledFn* =
  proc(parent: string, k: KernelConf): Opt[bool] {.noSideEffect, raises: [].}

func ignoredGateWarnings*[T](
    panel: CompiledPanel,
    session: KnobSession[T],
    metas: openArray[KnobMeta],
    presetRank: KnobRank,
    k: KernelConf,
    userMixNodesLen: int,
    parentCheck: ParentEnabledFn = kernelParentFeatureEnabled,
): seq[string] =
  ## Reports user-set options whose resolved feature gate is off.
  let prov = session.provenance
  var parentOf: Table[string, string]
  for (child, parent) in panel.gates:
    parentOf[child] = parent
  var parentIdx: Table[string, int]
  for i, p in panel.gateParents:
    parentIdx[p] = i
  var byParent = newSeq[seq[string]](panel.gateParents.len)
  var warnings: seq[string]
  for m in metas:
    if not parentOf.hasKey(m.name) or not prov.hasKey(m.name) or
        not outranks(panel.precedence, prov.getOrDefault(m.name), presetRank):
      continue
    let defVal = session.deferredVal(m.name)
    if m.isBool:
      if defVal.isSome():
        if defVal.get().items.len == 1 and
            not parseKnobScalar(bool, defVal.get().items[0]).valueOr(true):
          continue
      elif readKnobStr(session.state, m.name).get("") == "false":
        continue
    elif m.isRepeatable:
      if defVal.isSome():
        if defVal.get().items.len == 0:
          continue
      elif readKnobStr(session.state, m.name).get("") == "[]":
        continue
    var anc = parentOf.getOrDefault(m.name)
    var offParent = ""
    while anc.len > 0:
      if not parentCheck(anc, k).get(true):
        offParent = anc
        break
      anc = parentOf.getOrDefault(anc)
    if offParent.len > 0:
      let msg = "--" & m.name & " is ignored: --" & offParent & " is not enabled"
      if parentIdx.hasKey(offParent):
        byParent[parentIdx.getOrDefault(offParent)].add(msg)
      else:
        warnings.add(msg)
  var ordered: seq[string]
  for bucket in byParent:
    ordered.add(bucket)
  ordered.add(warnings)
  if k.protocolsConf.mix.enabled and k.networkConf.mix.keyRotation and
      userMixNodesLen > 0:
    ordered.add(
      "--mixnode is ignored: with mix key rotation, mix keys come from discovery only"
    )
  return ordered

proc finalizeNetworkConf*(
    net: var NetworkConf, inp: NetworkFinalizeInput
): Result[void, string] =
  if not (inp.relayOn and net.rln.required):
    net.rln = RlnNetworkConf(required: net.rln.required, validation: net.rln.validation)
  net.clusterId = inp.clusterId.get(net.clusterId)
  net.sharding =
    ?resolveSharding(inp.autoshardingShards, inp.numShardsInNetwork, net.sharding)
  if inp.maxMessageSize != "":
    net.maxMessageSizeBytes = parseMsgSize(inp.maxMessageSize).valueOr:
      return err("invalid max message size: " & error)
  net.protectedShards = inp.protectedShards
  if inp.extraListenShards.len > 0:
    net.extraListenShards = inp.extraListenShards

  let presetEntryNodes = net.entryNodes
  net.entryNodes = inp.userEntryNodes & net.entryNodes
  var kadNodes = inp.userKadBootstrapNodes & net.discovery.kadBootstrapNodes
  net.discovery.kademlia =
    if inp.hasEnableKadDiscovery:
      inp.enableKadDiscovery
    else:
      inp.presetHadKad or (not inp.hasPreset and kadNodes.len > 0)
  if net.discovery.kademlia and inp.pluginKadDiscovery and inp.hasPreset and
      not inp.presetHadKad:
    let staticNodes = entryStaticNodes(presetEntryNodes).valueOr:
      return
        err("could not add the preset's entry nodes to the Kademlia nodes: " & error)
    kadNodes.add(staticNodes)
  net.discovery.kadBootstrapNodes = kadNodes
  if inp.hasRendezvous:
    net.discovery.rendezvous = Opt.some(inp.rendezvous)
  net.discovery.discv5 = inp.discv5Discovery
  net.rln.enabled =
    if inp.hasRlnRelay:
      Opt.some(inp.rlnRelay)
    else:
      Opt.none(bool)
  if inp.rlnEthContractAddress != "" and net.rln.enabled != Opt.some(false):
    net.rln.ethContractAddress = inp.rlnEthContractAddress
  if inp.rlnChainId != 0'u64:
    net.rln.chainId = inp.rlnChainId.u256
  if inp.rlnEpochSizeSec.isSome():
    net.rln.epochSizeSec = inp.rlnEpochSizeSec.get()
  if inp.hasRlnDisableValidation:
    net.rln.validation = not inp.rlnDisableValidation
  if inp.hasMixKeyRotation:
    net.mix.keyRotation = inp.mixKeyRotation
  net.mix.nodes = inp.userMixNodes & net.mix.nodes
  net.mix.rlnIdentifierHex = inp.mixRlnIdentifierHex
  net.mix.rlnMetadataTopic = inp.mixRlnMetadataTopic
  return ok()

{.pop.}
