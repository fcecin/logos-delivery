## Single source of truth for all 91 kernel configuration options.
##
## JSON and CLI frontends derive parsing, warnings, and metadata from this file.

{.push raises: [].}

import results
import logos_delivery/conf/[conf_schema, kernel_conf_draft, value_parsers]

export conf_schema, kernel_conf_draft

type OptParseKind {.pure.} = enum
  pkDefault
  pkEthRpcUrl

const KnownKernelParents = [
  "store", "store-sync", "rest", "metrics-server", "discv5-discovery",
  "websocket-support", "websocket-secure-support", "quic-support", "mix",
  "enable-kad-discovery", "rln-relay",
]

template forEachKernelOption(draft: var KernelConfDraft, op: untyped) =
  ## Declarative catalog of every kernel option.
  ## Signature of `op`: `(name, field, desc, alias, parent, hidden, parseKind)`.
  op(
    "log-level", draft.log.level,
    "Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL.", "", "",
    false, pkDefault,
  )
  op(
    "log-format", draft.log.format, "Specifies log format: TEXT or JSON.", "", "",
    false, pkDefault,
  )
  op(
    "log-output", draft.log.output,
    "Where logs are written: stdout, stderr or a file path (empty keeps current).", "",
    "", false, pkDefault,
  )
  op(
    "rln-relay-cred-path", draft.rln.credPath,
    "Path for persisting RLN relay credentials.", "", "rln-relay", false, pkDefault,
  )
  op(
    "rln-relay-eth-client-address", draft.rln.ethClientUrls,
    "HTTP address of an Ethereum testnet client.", "ethClientUrls", "rln-relay", false,
    pkEthRpcUrl,
  )
  op(
    "rln-relay-eth-contract-address", draft.rlnEthContractAddress,
    "Address of the RLN membership contract.", "", "rln-relay", false, pkDefault,
  )
  op(
    "rln-relay-chain-id", draft.rlnChainId, "Chain ID of the RLN membership contract.",
    "", "rln-relay", false, pkDefault,
  )
  op(
    "rln-relay-cred-password", draft.rln.credPassword,
    "Password for encrypting RLN credentials.", "", "rln-relay", false, pkDefault,
  )
  op(
    "rln-relay-user-message-limit", draft.rln.userMessageLimit,
    "User message limit for RLN membership registration.", "", "rln-relay", false,
    pkDefault,
  )
  op(
    "rln-relay-epoch-sec", draft.rlnEpochSizeSec,
    "Epoch size in seconds used to rate limit RLN memberships.", "rlnEpochSizeSec",
    "rln-relay", false, pkDefault,
  )
  op(
    "max-msg-size", draft.maxMessageSize,
    "Maximum message size (e.g. 150KiB, 1024KiB).", "maxMessageSize", "", false,
    pkDefault,
  )
  op(
    "protected-shard", draft.protectedShards,
    "Shards and public keys for signed message validation (shard:pubkey).",
    "protectedShards", "", false, pkDefault,
  )
  op(
    "preset", draft.preset,
    "Network preset: twn, logos.dev, logos.test, status.prod or status.staging.", "",
    "", false, pkDefault,
  )
  op(
    "cluster-id", draft.clusterId, "Cluster id that the node is running in.", "", "",
    false, pkDefault,
  )
  op(
    "nodekey", draft.nodeKey, "P2P node private key as 64-char hex string.", "", "",
    false, pkDefault,
  )
  op(
    "listen-address", draft.listenAddress,
    "Listening address for LibP2P and Discovery v5 traffic.", "", "", false, pkDefault,
  )
  op(
    "tcp-port", draft.tcpPort,
    "TCP listening port (0 auto-assigns; default 0 in FFI messaging mode, 60000 on CLI/kernel-only).",
    "", "", false, pkDefault,
  )
  op(
    "nat", draft.nat, "NAT method: any, none, upnp, pmp or extip:<IP>.", "", "", false,
    pkDefault,
  )
  op(
    "ext-multiaddr", draft.extMultiAddrs,
    "External multiaddresses to advertise to the network.", "extMultiAddrs", "", false,
    pkDefault,
  )
  op(
    "max-connections", draft.peerManager.maxConnections,
    "Maximum allowed number of libp2p connections.", "", "", false, pkDefault,
  )
  op(
    "relay-service-ratio", draft.peerManager.relayServiceRatio,
    "Percentage ratio of relay peers to service peers.", "", "", false, pkDefault,
  )
  op(
    "ip-colocation-limit", draft.peerManager.colocationLimit,
    "Maximum allowed peers from the same IP (0 disables).", "colocationLimit", "",
    false, pkDefault,
  )
  op(
    "peer-persistence", draft.peerManager.peerPersistence, "Enable peer persistence.",
    "", "", false, pkDefault,
  )
  op(
    "dns-addrs-name-server", draft.dnsNameServers,
    "DNS name server IPs for DNS multiaddr resolution.", "dnsAddrsNameServers", "",
    false, pkDefault,
  )
  op(
    "dns4-domain-name", draft.dns4DomainName,
    "Domain name resolving to the node's public IPv4 address.", "", "", false, pkDefault,
  )
  op(
    "circuit-relay-client", draft.circuitRelayClient,
    "Run the node as a circuit-relay client.", "", "", false, pkDefault,
  )
  op(
    "relay", draft.relay, "Enable relay protocol (defaults by mode; true on CLI).", "",
    "", false, pkDefault,
  )
  op(
    "relay-shard-manager", draft.peerManager.relayShardedPeerManagement,
    "Enable shard-aware peer manager for relay protocol.", "relayShardedPeerManagement",
    "", false, pkDefault,
  )
  op(
    "rln-relay", draft.rlnRelay,
    "Enable spam protection through RLN relay (defaults by preset).", "", "", false,
    pkDefault,
  )
  op(
    "rln-relay-membership-index", draft.rln.credIndex,
    "Index of the on-chain RLN commitment to use.", "rlnRelayCredIndex", "rln-relay",
    false, pkDefault,
  )
  op(
    "rln-disable-validation", draft.rlnDisableValidation,
    "Disable validation of RLN proofs on received messages.", "", "", false, pkDefault,
  )
  op(
    "entry-node", draft.userEntryNodes,
    "Entry node addresses (enrtree:, enr:, or multiaddr).", "entryNodes", "", false,
    pkDefault,
  )
  op(
    "num-shards-in-network", draft.numShardsInNetwork,
    "Enable auto-sharding with this number of shards.", "", "", false, pkDefault,
  )
  op(
    "shard", draft.subscriptions.shards, "Shard indices to subscribe to.", "shards", "",
    false, pkDefault,
  )
  op(
    "autosharding-shards", draft.autoshardingShards,
    "Explicit shard ids used by auto-sharding (order changes how content topics map to shards).",
    "", "", false, pkDefault,
  )
  op(
    "extra-listen-shard", draft.extraListenShards,
    "Deprecated: extra shards to listen on during shard migration.",
    "extraListenShards", "", false, pkDefault,
  )
  op(
    "content-topic", draft.subscriptions.contentTopics,
    "Default content topics to subscribe to.", "contentTopics", "", false, pkDefault,
  )
  op("store", draft.store, "Enable store protocol service.", "", "", false, pkDefault)
  op(
    "storenode", draft.storeNode, "Peer multiaddress to query for storage.", "", "",
    false, pkDefault,
  )
  op(
    "configured-store-nodes-only", draft.configuredStoreNodesOnly,
    "Query only configured store nodes, never discovered peers.", "", "", false,
    pkDefault,
  )
  op(
    "store-message-retention-policy", draft.archive.messageRetentionPolicy,
    "Message store retention policy (time:<seconds> and/or size:<n>MB|GB, separated by ';').",
    "", "store", false, pkDefault,
  )
  op(
    "store-message-db-url", draft.archive.messageDbUrl,
    "Database URL for the message store.", "", "store", false, pkDefault,
  )
  op(
    "store-message-db-vacuum", draft.archive.messageDbVacuum,
    "Run SQLite vacuum on startup.", "", "store", false, pkDefault,
  )
  op(
    "store-max-num-db-connections", draft.archive.maxNumDbConnections,
    "Maximum number of database connections for store.", "", "store", false, pkDefault,
  )
  op(
    "store-sync", draft.storeSyncEnabled, "Enable store sync protocol.", "", "store",
    false, pkDefault,
  )
  op(
    "store-sync-interval", draft.storeSyncConf.intervalSec,
    "Interval in seconds between store sync rounds.", "", "store-sync", false, pkDefault,
  )
  op(
    "store-sync-range", draft.storeSyncConf.rangeSec,
    "Time range in seconds covered by each store sync.", "", "store-sync", false,
    pkDefault,
  )
  op(
    "store-sync-relay-jitter", draft.storeSyncConf.relayJitterSec,
    "Max message propagation jitter in seconds for store sync.", "", "store-sync", true,
    pkDefault,
  )
  op(
    "filter", draft.filter,
    "Enable filter protocol service (defaults by mode; true on CLI).", "", "", false,
    pkDefault,
  )
  op(
    "filternode", draft.filterNode, "Peer multiaddr to request content filtering from.",
    "", "", false, pkDefault,
  )
  op(
    "lightpush", draft.lightpush,
    "Enable lightpush protocol service (defaults by mode; true on CLI).", "", "", false,
    pkDefault,
  )
  op(
    "lightpushnode", draft.lightpushNode,
    "Peer multiaddr to publish messages via lightpush.", "", "", false, pkDefault,
  )
  op(
    "rest", draft.restEnabled, "Enable Waku REST HTTP server.", "", "", false, pkDefault
  )
  op(
    "rest-address", draft.restConf.listenAddress,
    "Listening address of the REST HTTP server.", "", "rest", false, pkDefault,
  )
  op(
    "rest-port", draft.restConf.port, "Listening port of the REST HTTP server.", "",
    "rest", false, pkDefault,
  )
  op(
    "rest-relay-cache-capacity", draft.restConf.relayCacheCapacity,
    "Capacity of the Relay REST API message cache.", "", "rest", false, pkDefault,
  )
  op(
    "rest-messaging-cache-capacity", draft.restConf.messagingCacheCapacity,
    "Capacity of the Messaging REST API received-messages cache.", "", "rest", false,
    pkDefault,
  )
  op(
    "rest-admin", draft.restConf.admin, "Enable REST HTTP Admin API.", "", "rest",
    false, pkDefault,
  )
  op(
    "rest-allow-origin", draft.restConf.allowOrigin,
    "Allowed CORS origins for the REST HTTP server.", "", "rest", false, pkDefault,
  )
  op(
    "metrics-server", draft.metricsEnabled, "Enable Prometheus metrics HTTP server.",
    "", "", false, pkDefault,
  )
  op(
    "metrics-server-address", draft.metricsConf.httpAddress,
    "Listening address of the metrics server.", "", "metrics-server", false, pkDefault,
  )
  op(
    "metrics-server-port", draft.metricsConf.httpPort,
    "Listening port of the metrics server.", "", "metrics-server", false, pkDefault,
  )
  op(
    "dns-discovery-url", draft.enrTreeUrl, "DNS discovery enrtree URL.", "", "", false,
    pkDefault,
  )
  op(
    "discv5-discovery", draft.discv5Discovery,
    "Enable Discovery v5 (defaults by preset or mode; true on CLI without a preset).",
    "", "", false, pkDefault,
  )
  op(
    "discv5-udp-port", draft.discv5UdpPort,
    "Listening UDP port for Discovery v5 (0 auto-assigns; default 0 in FFI messaging mode, 9000 on CLI/kernel-only).",
    "", "discv5-discovery", false, pkDefault,
  )
  op(
    "discv5-enr-auto-update", draft.discv5EnrAutoUpdate,
    "Automatically update ENR with external IP/UDP port.", "", "discv5-discovery",
    false, pkDefault,
  )
  op(
    "peer-exchange", draft.peerExchange,
    "Enable peer exchange responder service (defaults by mode; true on CLI).", "", "",
    false, pkDefault,
  )
  op(
    "peer-exchange-node", draft.peerExchangeNode,
    "Peer multiaddr to send peer exchange requests to.", "", "", false, pkDefault,
  )
  op(
    "rendezvous", draft.rendezvous,
    "Enable rendezvous discovery server (defaults by preset).", "", "", false, pkDefault,
  )
  op(
    "mix", draft.mix, "Enable mix protocol (defaults by preset).", "", "", false,
    pkDefault,
  )
  op(
    "mixkey", draft.mixKey, "Mix private key as 64-char hex string.", "", "mix", false,
    pkDefault,
  )
  op(
    "mixnode", draft.userMixNodes, "Mix nodes to seed the pool (multiaddr:mixPubKey).",
    "mixnodes", "mix", false, pkDefault,
  )
  op(
    "mix-allow-all-addresses", draft.mixAllowAllAddresses,
    "Allow mix hops at private, loopback, or circuit addresses.", "", "mix", false,
    pkDefault,
  )
  op(
    "mix-key-rotation", draft.mixKeyRotation, "Rotate the mix key on a timer.", "",
    "mix", false, pkDefault,
  )
  op(
    "mix-rln-registry-id", draft.mixRlnRegistryId,
    "Shared RLN module registry id for mix per-hop proofs (requires --mix).", "", "",
    false, pkDefault,
  )
  op(
    "mix-rln-identifier-hex", draft.mixRlnIdentifierHex,
    "Mix application RLN identifier (32-byte hex).", "", "mix", false, pkDefault,
  )
  op(
    "mix-rln-metadata-topic", draft.mixRlnMetadataTopic,
    "Content topic for mix proof metadata.", "", "mix", false, pkDefault,
  )
  op(
    "enable-kad-discovery", draft.enableKadDiscovery,
    "Enable extended Kademlia discovery.", "", "", false, pkDefault,
  )
  op(
    "kad-bootstrap-node", draft.userKadBootstrapNodes,
    "Kademlia discovery bootstrap peer multiaddresses (enables Kademlia without a preset; requires --enable-kad-discovery with a preset).",
    "kadBootstrapNodes", "enable-kad-discovery", false, pkDefault,
  )
  op(
    "kad-random-lookup-interval", draft.kademliaRandomLookupIntervalSec,
    "Seconds between random Kademlia lookups (0 disables).",
    "kadRandomLookupIntervalSec", "enable-kad-discovery", false, pkDefault,
  )
  op(
    "kad-service-lookup-interval", draft.kademliaServiceLookupIntervalSec,
    "Seconds between service-specific Kademlia lookups.", "kadServiceLookupIntervalSec",
    "enable-kad-discovery", false, pkDefault,
  )
  op(
    "plugin-kad-discovery", draft.pluginKadDiscovery,
    "Run Kademlia discovery via an external plugin.", "", "enable-kad-discovery", false,
    pkDefault,
  )
  op(
    "websocket-support", draft.wsEnabled, "Enable WebSocket transport.", "", "", false,
    pkDefault,
  )
  op(
    "websocket-port", draft.wsPort,
    "WebSocket listening port (0 auto-assigns; default 0 in FFI messaging mode, 8000 on CLI/kernel-only).",
    "", "websocket-support", false, pkDefault,
  )
  op(
    "websocket-secure-support", draft.wsSecure,
    "Enable secure WebSocket (WSS) transport (implies --websocket-support).", "", "",
    false, pkDefault,
  )
  op(
    "websocket-secure-key-path", draft.wsKeyPath, "TLS key path for secure WebSocket.",
    "", "websocket-secure-support", false, pkDefault,
  )
  op(
    "websocket-secure-cert-path", draft.wsCertPath,
    "TLS certificate path for secure WebSocket.", "", "websocket-secure-support", false,
    pkDefault,
  )
  op("quic-support", draft.quic, "Enable QUIC transport.", "", "", false, pkDefault)
  op(
    "quic-port", draft.quicPort, "QUIC UDP listening port (defaults to TCP port).", "",
    "quic-support", false, pkDefault,
  )
  op(
    "rate-limit", draft.rateLimits,
    "Service protocol rate limits (e.g. lightpush:100/1s).", "rateLimits", "", false,
    pkDefault,
  )
  op(
    "local-storage-path", draft.storagePath, "Path to store local data.", "", "", false,
    pkDefault,
  )

func buildKernelOptionMetas(ephemeralPorts: bool): seq[OptionMeta] =
  var def = KernelConfDraft.init(ephemeralPorts = ephemeralPorts)
  var metas = newSeqOfCap[OptionMeta](96)
  template collect(
      optName: string,
      field: untyped,
      optDesc, optAlias, optParent: string,
      isHidden: bool,
      parseKind: OptParseKind,
  ) =
    discard parseKind
    metas.add(
      initOptionMeta(
        optName, field, optDesc, alias = optAlias, parent = optParent, hidden = isHidden
      )
    )

  forEachKernelOption(def, collect)
  return metas

const
  KernelMetasCli = buildKernelOptionMetas(ephemeralPorts = false)
  KernelMetasEphemeral = buildKernelOptionMetas(ephemeralPorts = true)

static:
  assertSchemaUnique(KernelMetasCli)
  for m in KernelMetasCli:
    if m.parent.len > 0:
      doAssert m.parent in KnownKernelParents,
        "unhandled kernel option parent in parentFeatureEnabled: " & m.parent

func kernelOptionMetas*(ephemeralPorts = false): seq[OptionMeta] =
  ## Returns precomputed metadata for all kernel options.
  if ephemeralPorts: KernelMetasEphemeral else: KernelMetasCli

func resolveKernelKey*(rawKey: string, allowAlias = true): Opt[string] =
  ## Maps a case-insensitive kebab-case key (or camelCase alias when allowed)
  ## to its canonical kebab-case kernel option name.
  resolveOptionKey(KernelMetasCli, rawKey, allowAlias = allowAlias)

func parentFeatureEnabled(parent: string, k: KernelConf): bool =
  let (p, net, t) = (k.protocolsConf, k.networkConf, k.nodeConf.transport)
  case parent
  of "store":
    p.store.enabled
  of "store-sync":
    p.store.enabled and p.store.sync.isSome()
  of "rest":
    k.nodeConf.rest.isSome()
  of "metrics-server":
    k.nodeConf.metrics.isSome()
  of "discv5-discovery":
    net.discovery.discv5
  of "websocket-support":
    t.websocket.isSome()
  of "websocket-secure-support":
    t.websocket.isSome() and t.websocket.get().secureConf.isSome()
  of "quic-support":
    t.quic
  of "mix":
    p.mix.enabled
  of "enable-kad-discovery":
    net.discovery.kademlia
  of "rln-relay":
    k.rlnEnabled().get(false) and
      (net.rln.ethContractAddress != "" or k.nodeConf.rln.credPath != "")
  else:
    true

func parentIndex(parent: string): int =
  for i, p in KnownKernelParents:
    if p == parent:
      return i
  return -1

func ignoredKernelOptionWarnings*(draft: KernelConfDraft, k: KernelConf): seq[string] =
  ## Reports options set to non-default values whose parent feature is disabled in `k`.
  var def = KernelConfDraft.init(ephemeralPorts = draft.ephemeralPorts)
  var defFp = newSeqOfCap[string](KernelMetasCli.len)
  template collectDef(
      optName: string,
      field: untyped,
      optDesc, optAlias, optParent: string,
      isHidden: bool,
      parseKind: OptParseKind,
  ) =
    discard (optName, optDesc, optAlias, isHidden, parseKind)
    if optParent.len > 0:
      defFp.add(fieldFingerprint(field))
    else:
      defFp.add("")

  forEachKernelOption(def, collectDef)

  var byParent: array[KnownKernelParents.len, seq[string]]
  var d = draft
  var idx = 0
  template checkOpt(
      optName: string,
      field: untyped,
      optDesc, optAlias, optParent: string,
      isHidden: bool,
      parseKind: OptParseKind,
  ) =
    discard (optDesc, optAlias, isHidden, parseKind)
    if optParent.len > 0 and not parentFeatureEnabled(optParent, k):
      let isSet =
        if optName == "plugin-kad-discovery":
          when typeof(field) is Opt[bool]:
            field.get(false)
          else:
            false
        elif optName == "rln-relay-eth-client-address":
          when typeof(field) is seq[string]:
            fieldFingerprint(field) != defFp[idx] and field.len > 0
          else:
            false
        else:
          fieldFingerprint(field) != defFp[idx]
      if isSet:
        let pIdx = parentIndex(optParent)
        if pIdx >= 0:
          byParent[pIdx].add(
            "--" & optName & " is ignored: --" & optParent & " is not enabled"
          )
    idx.inc()

  forEachKernelOption(d, checkOpt)

  var warnings: seq[string]
  for bucket in byParent:
    warnings.add(bucket)

  if k.protocolsConf.mix.enabled and k.networkConf.mix.keyRotation and
      draft.userMixNodes.len > 0:
    warnings.add(
      "--mixnode is ignored: with mix key rotation, mix keys come from discovery only"
    )
  return warnings

proc applyKernelOption*(
    draft: var KernelConfDraft,
    canonicalKey: string,
    val: ConfigVal,
    displayKey = "",
    errPrefix = "Invalid value for",
): Result[void, string] =
  ## Strictly parses and assigns one kernel option onto `draft`.
  let shown = if displayKey.len > 0: displayKey else: canonicalKey
  template assignOpt(
      optName: string,
      field: untyped,
      optDesc, optAlias, optParent: string,
      isHidden: bool,
      parseKind: OptParseKind,
  ) =
    discard (optDesc, optAlias, optParent, isHidden)
    if canonicalKey == optName:
      when parseKind == pkEthRpcUrl:
        return assignEthRpcUrlsField(field, shown, val, errPrefix)
      else:
        return assignField(field, shown, val, errPrefix)

  forEachKernelOption(draft, assignOpt)
  return err("Unknown kernel option: '" & shown & "'")

{.pop.}
