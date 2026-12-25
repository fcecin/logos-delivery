{.push raises: [].}

import chronicles, chronos, results, knobs, knobs/scalars
import logos_delivery/conf/value_parsers

export ConfigurationError

const git_version* {.strdefine.} = "n/a"

func parseKnobScalar(
    T: type chronos.Duration, s: KnobScalar
): Result[chronos.Duration, string] =
  return ok(chronos.seconds(?parseDurationSeconds(s)))

knobs WakuCanaryConf:
  prog "wakucanary"
  version git_version
  address string, "Multiaddress of the peer node to dial.", abbr = "a"
  timeout chronos.Duration,
    "Connection timeout in seconds.", abbr = "t", default = chronos.seconds(20)
  protocols seq[string],
    "Required protocol (store, relay, lightpush, filter, ...).",
    name = "protocol",
    abbr = "p"
  logLevel LogLevel, "Sets the log level.", abbr = "l", default = LogLevel.INFO
  nodePort uint16, "Listening port for waku node.", abbr = "np", default = 60000'u16
  websocketSecureKeyPath string, "Secure websocket TLS key path."
  websocketSecureCertPath string, "Secure websocket TLS cert path."
  ping bool, "Ping the peer node to measure latency.", default = true
  shards seq[uint16], "Shard indices to subscribe to.", name = "shard", abbr = "s"
  clusterId uint16,
    "Cluster id that the node is running in.", abbr = "c", default = 1'u16

{.pop.}
