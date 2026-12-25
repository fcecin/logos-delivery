{.push raises: [].}

import chronicles, knobs, libp2p/crypto/crypto
import logos_delivery/conf/value_parsers

export IpAddress, Port, ConfigurationError, secret, reveal, EthRpcUrl

type Fleet* = enum
  none
  prod
  test

const git_version* {.strdefine.} = "n/a"

knobs Chat2Conf:
  prog "chat2"
  version git_version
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
  keepAlive bool, "Enable keep-alive for idle connections."
  clusterId uint16, "Cluster id that the node is running in.", default = 0'u16
  shards seq[uint16],
    "Shard indices to subscribe to.", name = "shard", default = @[0'u16]
  store bool, "Enable store protocol.", default = true
  storenode string, "Peer multiaddr to query for storage.", name = "storenode"
  filter bool, "Enable filter protocol."
  filternode string, "Peer multiaddr for content filtering.", name = "filternode"
  lightpush bool, "Enable lightpush protocol."
  lightpushnode string, "Peer multiaddr for lightpush.", name = "lightpushnode"
  metricsServer bool, "Enable the metrics server."
  metricsServerAddress IpAddress,
    "Metrics server listening address.", default = static parseIpAddress("127.0.0.1")
  metricsServerPort uint16, "Metrics server HTTP port.", default = 8008'u16
  metricsLogging bool, "Enable metrics logging.", default = true
  dnsDiscovery bool, "Deprecated: set dns-discovery-url instead."
  dnsDiscoveryUrl string, "URL for DNS node list (enrtree://<key>@<fqdn>)."
  dnsAddrsNameServers seq[IpAddress],
    "DNS name server IPs for DNS multiaddrs.", name = "dns-addrs-name-server"
  fleet Fleet, "Select the fleet to connect to.", default = Fleet.prod
  contentTopic string,
    "Content topic for chat messages.", default = "/toy-chat/2/huilong/proto"
  websocketSupport bool, "Enable websocket transport."
  websocketPort Port, "WebSocket listening port.", default = Port(8000)
  websocketSecureSupport bool, "Enable secure websocket transport."
  rlnRelay bool, "Enable spam protection through RLN relay."
  rlnRelayChainId uint, "Chain ID of the RLN contract.", default = 0'u
  rlnRelayCredPath string, "Path for persisting RLN relay credentials."
  rlnRelayCredIndex Opt[uint], "Index of the on-chain commitment to use."
  rlnRelayDynamic bool, "Enable on-chain dynamic group management."
  rlnRelayIdKey knobs.Secret[string], "RLN relay identity secret key as hex."
  rlnRelayIdCommitmentKey knobs.Secret[string],
    "RLN relay identity commitment key as hex."
  ethClientUrls seq[knobs.Secret[EthRpcUrl]],
    "HTTP address of an Ethereum testnet client.", name = "rln-relay-eth-client-address"
  rlnRelayEthContractAddress string, "Address of RLN membership contract."
  rlnRelayCredPassword knobs.Secret[string], "Password for encrypting RLN credentials."
  rlnRelayUserMessageLimit uint64,
    "User message limit for RLN registration.", default = 1'u64
  rlnEpochSizeSec uint64,
    "RLN rate-limit epoch size in seconds.",
    name = "rln-relay-epoch-sec",
    default = 1'u64

{.pop.}
