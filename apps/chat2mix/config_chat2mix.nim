{.push raises: [].}

import chronicles, knobs, libp2p/crypto/crypto
import logos_delivery/conf/value_parsers

export IpAddress, Port, ConfigurationError, secret, reveal

type Fleet* = enum
  none
  sandbox
  test

const git_version* {.strdefine.} = "n/a"

knobs Chat2Conf:
  prog "chat2mix"
  version git_version
  edgemode bool, "Run the app in edge mode.", name = "edge-mode", default = true
  logLevel LogLevel, "Sets the log level.", default = LogLevel.INFO
  nodekey Opt[knobs.Secret[crypto.PrivateKey]],
    "P2P node private key as 64-char hex string.", name = "nodekey"
  listenAddress IpAddress,
    "Listening address for LibP2P traffic.", default = static parseIpAddress("0.0.0.0")
  tcpPort Port, "TCP listening port.", default = Port(60000)
  udpPort Port, "UDP listening port.", default = Port(60000)
  portsShift uint16, "Add a shift to all port numbers.", default = 0'u16
  nat string, "NAT method: any, none, upnp, pmp, or extip:<IP>.", default = "any"
  dbPath string, "Database path for persistent storage."
  persistPeers bool, "Enable peer persistence."
  persistMessages bool, "Enable message persistence."
  relay bool, "Enable relay protocol.", default = true
  staticnodes seq[string],
    "Peer multiaddr to directly connect with.", name = "staticnode"
  mixnodes seq[MixNodePubInfo],
    "Mix node to seed pool (multiaddr:mixPubKey).", name = "mixnode"
  mixAllowAllAddresses bool,
    "Allow mix hops at private, loopback, or circuit addresses."
  mixKeyRotation bool, "Rotate the mix key on a timer."
  keepAlive bool, "Enable keep-alive for idle connections."
  clusterId uint16, "Cluster id that the node is running in.", default = 1'u16
  numShardsInNetwork uint32, "Number of shards in the network.", default = 8'u32
  shards seq[uint16],
    "Shard indices to subscribe to.",
    name = "shard",
    default = @[0'u16, 1, 2, 3, 4, 5, 6, 7]
  store bool, "Enable store protocol."
  storenode string, "Peer multiaddr to query for storage.", name = "storenode"
  filter bool, "Enable filter protocol."
  lightpush bool, "Enable lightpush protocol."
  servicenode string, "Peer multiaddr for lightpush and filter.", name = "servicenode"
  metricsServer bool, "Enable the metrics server."
  metricsServerAddress IpAddress,
    "Metrics server listening address.", default = static parseIpAddress("127.0.0.1")
  metricsServerPort uint16, "Metrics server HTTP port.", default = 8008'u16
  metricsLogging bool, "Enable metrics logging.", default = true
  dnsDiscovery bool, "Deprecated: set dns-discovery-url instead."
  dnsDiscoveryUrl string, "URL for DNS node list (enrtree://<key>@<fqdn>)."
  dnsDiscoveryNameServers seq[IpAddress],
    "DNS name server IPs to query.", name = "dns-discovery-name-server"
  fleet Fleet, "Select the fleet to connect to.", default = Fleet.none
  contentTopic string,
    "Content topic for chat messages.", default = "/toy-chat/2/baixa-chiado/proto"
  websocketSupport bool, "Enable websocket transport."
  websocketPort Port, "WebSocket listening port.", default = Port(8000)
  websocketSecureSupport bool, "Enable secure websocket transport."
  kadBootstrapNodes seq[string],
    "Kademlia discovery bootstrap peer multiaddr.", name = "kad-bootstrap-node"

{.pop.}
