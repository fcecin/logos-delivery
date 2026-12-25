{.push raises: [].}

import chronicles, knobs, libp2p/crypto/crypto
import logos_delivery/conf/value_parsers

export IpAddress, Port, ConfigurationError, secret, reveal

const git_version* {.strdefine.} = "n/a"

knobs Chat2MatterbridgeConf:
  prog "chat2bridge"
  version git_version
  logLevel LogLevel, "Sets the log level.", default = LogLevel.INFO
  listenAddress IpAddress,
    "Listening address for LibP2P traffic.", default = static parseIpAddress("0.0.0.0")
  libp2pTcpPort uint16, "Libp2p TCP listening port.", default = 9000'u16
  udpPort uint16, "UDP listening port.", default = 9000'u16
  portsShift uint16, "Add a shift to all default port numbers.", default = 0'u16
  nat string, "NAT method: any, none, upnp, pmp, or extip:<IP>.", default = "any"
  metricsServer bool, "Enable the metrics server."
  metricsServerAddress IpAddress,
    "Metrics server listening address.", default = static parseIpAddress("127.0.0.1")
  metricsServerPort uint16, "Metrics server HTTP port.", default = 8008'u16
  staticnodes seq[string],
    "Multiaddr of peer to directly connect with.", name = "staticnode"
  nodekey Opt[knobs.Secret[crypto.PrivateKey]],
    "P2P node private key as hex.", name = "nodekey"
  store bool, "Start store protocol.", default = true
  filter bool, "Start filter protocol."
  relay bool, "Start relay protocol.", default = true
  storenode string, "Multiaddr of peer for waku store protocol.", name = "storenode"
  filternode string, "Multiaddr of peer for waku filter protocol.", name = "filternode"
  mbHostAddress IpAddress,
    "Matterbridge host listening address.", default = static parseIpAddress("127.0.0.1")
  mbHostPort uint16, "Matterbridge host listening port.", default = 4242'u16
  mbGateway string, "Matterbridge gateway.", default = "gateway1"
  contentTopic string,
    "Content topic to bridge chat messages to.", default = "/toy-chat/2/huilong/proto"

{.pop.}
