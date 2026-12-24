{.push raises: [].}

import std/net, chronicles, libp2p/crypto/crypto
import logos_delivery/conf/[conf_ontology, value_parsers]

export IpAddress, Port, ConfigurationError

configType Chat2MatterbridgeConf:
  opt logLevel, LogLevel, "Sets the log level.", default = LogLevel.INFO
  opt listenAddress,
    IpAddress,
    "Listening address for LibP2P traffic.",
    default = static parseIpAddress("0.0.0.0")
  opt libp2pTcpPort, uint16, "Libp2p TCP listening port.", default = 9000'u16
  opt udpPort, uint16, "UDP listening port.", default = 9000'u16
  opt portsShift, uint16, "Add a shift to all default port numbers.", default = 0'u16
  opt nat, string, "NAT method: any, none, upnp, pmp, or extip:<IP>.", default = "any"
  opt metricsServer, bool, "Enable the metrics server."
  opt metricsServerAddress,
    IpAddress,
    "Metrics server listening address.",
    default = static parseIpAddress("127.0.0.1")
  opt metricsServerPort, uint16, "Metrics server HTTP port.", default = 8008'u16
  opt staticnodes,
    seq[string], "Multiaddr of peer to directly connect with.", name = "staticnode"
  opt nodekey, Opt[crypto.PrivateKey], "P2P node private key as hex.", name = "nodekey"
  opt store, bool, "Start store protocol.", default = true
  opt filter, bool, "Start filter protocol."
  opt relay, bool, "Start relay protocol.", default = true
  opt storenode,
    string, "Multiaddr of peer for waku store protocol.", name = "storenode"
  opt filternode,
    string, "Multiaddr of peer for waku filter protocol.", name = "filternode"
  opt mbHostAddress,
    IpAddress,
    "Matterbridge host listening address.",
    default = static parseIpAddress("127.0.0.1")
  opt mbHostPort, uint16, "Matterbridge host listening port.", default = 4242'u16
  opt mbGateway, string, "Matterbridge gateway.", default = "gateway1"
  opt contentTopic,
    string,
    "Content topic to bridge chat messages to.",
    default = "/toy-chat/2/huilong/proto"

const git_version* {.strdefine.} = "n/a"

static:
  assertSchemaUnique(schemaMetas(Chat2MatterbridgeConf()))

proc loadChat2BridgeConf*(
    args: openArray[string], readEnv = true
): Result[CliLoadOutput[Chat2MatterbridgeConf], string] =
  loadCliSchema(
    Chat2MatterbridgeConf(),
    "chat2bridge",
    git_version,
    ["chat2bridge"],
    args,
    readEnv = readEnv,
  )

proc loadChat2BridgeOrQuit(): Chat2MatterbridgeConf =
  loadCliOrQuit(Chat2MatterbridgeConf(), "chat2bridge", version = git_version)

proc load*(T: type Chat2MatterbridgeConf): T =
  loadChat2BridgeOrQuit()

{.pop.}
