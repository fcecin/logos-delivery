{.push raises: [].}

import chronicles, chronos, results, knobs, knobs/scalars
import logos_delivery/conf/value_parsers

export
  IpAddress, Port, formatKnobs, secret, reveal, EthRpcUrl, KnobNotice, KnobNoticeKind

const git_version* {.strdefine.} = "n/a"

func parseKnobScalar(
    T: type chronos.Duration, s: KnobScalar
): Result[chronos.Duration, string] =
  return ok(chronos.seconds(?parseDurationSeconds(s)))

knobs NetworkMonitorConf:
  prog "networkmonitor"
  version git_version
  logLevel LogLevel, "Sets the log level.", abbr = "l", default = LogLevel.INFO
  timeout chronos.Duration,
    "Connection timeout in seconds.", abbr = "t", default = chronos.seconds(10)
  bootstrapNodes seq[string],
    "Bootstrap ENR node.", name = "bootstrap-node", abbr = "b", default = @[""]
  dnsDiscoveryUrl string, "URL for DNS node list (enrtree://<key>@<fqdn>)."
  shards seq[uint16], "Shard indices to subscribe to.", name = "shard"
  numShardsInNetwork uint32, "Number of shards in the network.", default = 8'u32
  refreshInterval int,
    "Peer discovery refresh interval in seconds.", abbr = "r", default = 5
  clusterId uint16, "Cluster id that the node is running in.", default = 1'u16
  rlnRelay bool, "Enable spam protection through RLN relay.", default = true
  rlnRelayDynamic bool, "Enable on-chain dynamic RLN group management.", default = true
  ethClientUrls seq[Secret[EthRpcUrl]],
    "HTTP address of an Ethereum testnet client.", name = "rln-relay-eth-client-address"
  rlnRelayEthContractAddress string, "Address of RLN membership contract."
  rlnEpochSizeSec uint64,
    "RLN rate-limit epoch size in seconds.",
    name = "rln-relay-epoch-sec",
    default = 1'u64
  rlnRelayUserMessageLimit uint64,
    "User message limit for RLN registration.", default = 1'u64
  metricsServer bool, "Enable the metrics server.", default = true
  metricsServerAddress IpAddress,
    "Metrics server listening address.", default = static parseIpAddress("127.0.0.1")
  metricsServerPort uint16, "Metrics server HTTP port.", default = 8008'u16
  metricsRestAddress string,
    "Metrics REST server listening address.", default = "127.0.0.1"
  metricsRestPort uint16, "Metrics REST server HTTP port.", default = 8009'u16

proc loadNetworkMonitorConfWithNotices(): Result[
    tuple[conf: NetworkMonitorConf, notices: seq[KnobNotice]], string
] =
  let loaded = ?NetworkMonitorConf.parse()
  case loaded.kind
  of KnobLoadKind.klHelp, KnobLoadKind.klVersion:
    echo loaded.text
    quit(QuitSuccess)
  of KnobLoadKind.klLoaded:
    return ok((conf: loaded.session.state, notices: loaded.session.notices))

proc loadConfigWithNotices*(
    T: type NetworkMonitorConf
): Result[tuple[conf: NetworkMonitorConf, notices: seq[KnobNotice]], string] =
  return loadNetworkMonitorConfWithNotices()

proc loadConfig*(T: type NetworkMonitorConf): Result[NetworkMonitorConf, string] =
  let loaded = ?loadNetworkMonitorConfWithNotices()
  return ok(loaded.conf)

{.pop.}
