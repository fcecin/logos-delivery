{.push raises: [].}

import std/net, chronicles, chronos, results
import logos_delivery/conf/[conf_ontology, value_parsers]

export IpAddress, Port, formatRedacted

const git_version* {.strdefine.} = "n/a"

func parseConfigScalar*(
    T: type chronos.Duration, s: ConfigScalar
): Result[chronos.Duration, string] =
  return ok(chronos.seconds(?parseDurationSeconds(s)))

configType NetworkMonitorConf:
  opt logLevel, LogLevel, "Sets the log level.", abbr = "l", default = LogLevel.INFO
  opt timeout,
    chronos.Duration,
    "Connection timeout in seconds.",
    abbr = "t",
    default = chronos.seconds(10)
  opt bootstrapNodes,
    seq[string],
    "Bootstrap ENR node.",
    name = "bootstrap-node",
    abbr = "b",
    default = @[""]
  opt dnsDiscoveryUrl, string, "URL for DNS node list (enrtree://<key>@<fqdn>)."
  opt shards, seq[uint16], "Shard indices to subscribe to.", name = "shard"
  opt numShardsInNetwork, uint32, "Number of shards in the network.", default = 8'u32
  opt refreshInterval,
    int, "Peer discovery refresh interval in seconds.", abbr = "r", default = 5
  opt clusterId, uint16, "Cluster id that the node is running in.", default = 1'u16
  opt rlnRelay, bool, "Enable spam protection through RLN relay.", default = true
  opt rlnRelayDynamic,
    bool, "Enable on-chain dynamic RLN group management.", default = true
  opt ethClientUrls,
    seq[string],
    "HTTP address of an Ethereum testnet client.",
    name = "rln-relay-eth-client-address",
    tag = "eth-rpc-url"
  opt rlnRelayEthContractAddress, string, "Address of RLN membership contract."
  opt rlnEpochSizeSec,
    uint64,
    "RLN rate-limit epoch size in seconds.",
    name = "rln-relay-epoch-sec",
    default = 1'u64
  opt rlnRelayUserMessageLimit,
    uint64, "User message limit for RLN registration.", default = 1'u64
  opt metricsServer, bool, "Enable the metrics server.", default = true
  opt metricsServerAddress,
    IpAddress,
    "Metrics server listening address.",
    default = static parseIpAddress("127.0.0.1")
  opt metricsServerPort, uint16, "Metrics server HTTP port.", default = 8008'u16
  opt metricsRestAddress,
    string, "Metrics REST server listening address.", default = "127.0.0.1"
  opt metricsRestPort, uint16, "Metrics REST server HTTP port.", default = 8009'u16

static:
  assertSchemaUnique(schemaMetas(NetworkMonitorConf()))

proc loadNetworkMonitorConf*(
    args: openArray[string], readEnv = true
): Result[CliLoadOutput[NetworkMonitorConf], string] =
  loadCliSchema(
    NetworkMonitorConf(),
    "networkmonitor",
    git_version,
    ["networkmonitor"],
    args,
    readEnv = readEnv,
  )

proc loadNetworkMonitor(): Result[NetworkMonitorConf, string] =
  let loaded = ?loadCliSchema(
    NetworkMonitorConf(),
    "networkmonitor",
    git_version,
    ["networkmonitor"],
    readEnv = true,
  )
  case loaded.kind
  of CliLoadKind.ShowHelp, CliLoadKind.ShowVersion:
    echo loaded.text
    quit(QuitSuccess)
  of CliLoadKind.Loaded:
    return ok(loaded.conf)

proc loadConfig*(T: type NetworkMonitorConf): Result[T, string] =
  loadNetworkMonitor()

{.pop.}
