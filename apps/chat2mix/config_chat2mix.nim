{.push raises: [].}

import std/net, chronicles, libp2p/crypto/crypto
import
  logos_delivery/conf/[conf_ontology, value_parsers],
  logos_delivery/waku/[waku_core, waku_mix]

export IpAddress, Port, ConfigurationError

type Fleet* = enum
  none
  sandbox
  test

configType Chat2Conf:
  opt edgemode, bool, "Run the app in edge mode.", name = "edge-mode", default = true
  opt logLevel, LogLevel, "Sets the log level.", default = LogLevel.INFO
  opt nodekey,
    Opt[crypto.PrivateKey],
    "P2P node private key as 64-char hex string.",
    name = "nodekey"
  opt listenAddress,
    IpAddress,
    "Listening address for LibP2P traffic.",
    default = static parseIpAddress("0.0.0.0")
  opt tcpPort, Port, "TCP listening port.", default = Port(60000)
  opt udpPort, Port, "UDP listening port.", default = Port(60000)
  opt portsShift, uint16, "Add a shift to all port numbers.", default = 0'u16
  opt nat, string, "NAT method: any, none, upnp, pmp, or extip:<IP>.", default = "any"
  opt dbPath, string, "Database path for persistent storage."
  opt persistPeers, bool, "Enable peer persistence."
  opt persistMessages, bool, "Enable message persistence."
  opt relay, bool, "Enable relay protocol.", default = true
  opt staticnodes,
    seq[string], "Peer multiaddr to directly connect with.", name = "staticnode"
  opt mixnodes,
    seq[MixNodePubInfo],
    "Mix node to seed pool (multiaddr:mixPubKey).",
    name = "mixnode"
  opt mixAllowAllAddresses,
    bool, "Allow mix hops at private, loopback, or circuit addresses."
  opt mixKeyRotation, bool, "Rotate the mix key on a timer."
  opt keepAlive, bool, "Enable keep-alive for idle connections."
  opt clusterId, uint16, "Cluster id that the node is running in.", default = 1'u16
  opt numShardsInNetwork, uint32, "Number of shards in the network.", default = 8'u32
  opt shards,
    seq[uint16],
    "Shard indices to subscribe to.",
    name = "shard",
    default = @[0'u16, 1, 2, 3, 4, 5, 6, 7]
  opt store, bool, "Enable store protocol."
  opt storenode, string, "Peer multiaddr to query for storage.", name = "storenode"
  opt filter, bool, "Enable filter protocol."
  opt lightpush, bool, "Enable lightpush protocol."
  opt servicenode,
    string, "Peer multiaddr for lightpush and filter.", name = "servicenode"
  opt metricsServer, bool, "Enable the metrics server."
  opt metricsServerAddress,
    IpAddress,
    "Metrics server listening address.",
    default = static parseIpAddress("127.0.0.1")
  opt metricsServerPort, uint16, "Metrics server HTTP port.", default = 8008'u16
  opt metricsLogging, bool, "Enable metrics logging.", default = true
  opt dnsDiscovery, bool, "Deprecated: set dns-discovery-url instead."
  opt dnsDiscoveryUrl, string, "URL for DNS node list (enrtree://<key>@<fqdn>)."
  opt dnsDiscoveryNameServers,
    seq[IpAddress], "DNS name server IPs to query.", name = "dns-discovery-name-server"
  opt fleet, Fleet, "Select the fleet to connect to.", default = Fleet.none
  opt contentTopic,
    string,
    "Content topic for chat messages.",
    default = "/toy-chat/2/baixa-chiado/proto"
  opt websocketSupport, bool, "Enable websocket transport."
  opt websocketPort, Port, "WebSocket listening port.", default = Port(8000)
  opt websocketSecureSupport, bool, "Enable secure websocket transport."
  opt kadBootstrapNodes,
    seq[string],
    "Kademlia discovery bootstrap peer multiaddr.",
    name = "kad-bootstrap-node"

const git_version* {.strdefine.} = "n/a"

static:
  assertSchemaUnique(schemaMetas(Chat2Conf()))

proc loadChat2MixConf*(
    args: openArray[string], readEnv = true
): Result[CliLoadOutput[Chat2Conf], string] =
  loadCliSchema(
    Chat2Conf(), "chat2mix", git_version, ["chat2mix"], args, readEnv = readEnv
  )

proc loadChat2MixOrQuit(): Chat2Conf =
  loadCliOrQuit(Chat2Conf(), "chat2mix", version = git_version)

proc load*(T: type Chat2Conf): T =
  loadChat2MixOrQuit()

{.pop.}
