{.push raises: [].}

import std/net, chronicles, libp2p/crypto/crypto
import logos_delivery/conf/[conf_ontology, value_parsers]

export IpAddress, Port, ConfigurationError

type Fleet* = enum
  none
  prod
  test

configType Chat2Conf:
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
  opt keepAlive, bool, "Enable keep-alive for idle connections."
  opt clusterId, uint16, "Cluster id that the node is running in.", default = 0'u16
  opt shards,
    seq[uint16], "Shard indices to subscribe to.", name = "shard", default = @[0'u16]
  opt store, bool, "Enable store protocol.", default = true
  opt storenode, string, "Peer multiaddr to query for storage.", name = "storenode"
  opt filter, bool, "Enable filter protocol."
  opt filternode, string, "Peer multiaddr for content filtering.", name = "filternode"
  opt lightpush, bool, "Enable lightpush protocol."
  opt lightpushnode, string, "Peer multiaddr for lightpush.", name = "lightpushnode"
  opt metricsServer, bool, "Enable the metrics server."
  opt metricsServerAddress,
    IpAddress,
    "Metrics server listening address.",
    default = static parseIpAddress("127.0.0.1")
  opt metricsServerPort, uint16, "Metrics server HTTP port.", default = 8008'u16
  opt metricsLogging, bool, "Enable metrics logging.", default = true
  opt dnsDiscovery, bool, "Deprecated: set dns-discovery-url instead."
  opt dnsDiscoveryUrl, string, "URL for DNS node list (enrtree://<key>@<fqdn>)."
  opt dnsAddrsNameServers,
    seq[IpAddress],
    "DNS name server IPs for DNS multiaddrs.",
    name = "dns-addrs-name-server"
  opt fleet, Fleet, "Select the fleet to connect to.", default = Fleet.prod
  opt contentTopic,
    string, "Content topic for chat messages.", default = "/toy-chat/2/huilong/proto"
  opt websocketSupport, bool, "Enable websocket transport."
  opt websocketPort, Port, "WebSocket listening port.", default = Port(8000)
  opt websocketSecureSupport, bool, "Enable secure websocket transport."
  opt rlnRelay, bool, "Enable spam protection through RLN relay."
  opt rlnRelayChainId, uint, "Chain ID of the RLN contract.", default = 0'u
  opt rlnRelayCredPath, string, "Path for persisting RLN relay credentials."
  opt rlnRelayCredIndex, Opt[uint], "Index of the on-chain commitment to use."
  opt rlnRelayDynamic, bool, "Enable on-chain dynamic group management."
  opt rlnRelayIdKey, string, "RLN relay identity secret key as hex."
  opt rlnRelayIdCommitmentKey, string, "RLN relay identity commitment key as hex."
  opt ethClientUrls,
    seq[string],
    "HTTP address of an Ethereum testnet client.",
    name = "rln-relay-eth-client-address",
    tag = "eth-rpc-url"
  opt rlnRelayEthContractAddress, string, "Address of RLN membership contract."
  opt rlnRelayCredPassword, string, "Password for encrypting RLN credentials."
  opt rlnRelayUserMessageLimit,
    uint64, "User message limit for RLN registration.", default = 1'u64
  opt rlnEpochSizeSec,
    uint64,
    "RLN rate-limit epoch size in seconds.",
    name = "rln-relay-epoch-sec",
    default = 1'u64

const git_version* {.strdefine.} = "n/a"

static:
  assertSchemaUnique(schemaMetas(Chat2Conf()))

proc loadChat2Conf*(
    args: openArray[string], readEnv = true
): Result[CliLoadOutput[Chat2Conf], string] =
  loadCliSchema(Chat2Conf(), "chat2", git_version, ["chat2"], args, readEnv = readEnv)

proc loadChat2OrQuit(): Chat2Conf =
  loadCliOrQuit(Chat2Conf(), "chat2", version = git_version)

proc load*(T: type Chat2Conf): T =
  loadChat2OrQuit()

{.pop.}
