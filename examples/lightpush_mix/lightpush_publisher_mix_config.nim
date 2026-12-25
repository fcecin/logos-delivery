{.push raises: [].}

import knobs, logos_delivery/conf/value_parsers

knobs LightPushMixConf:
  prog "lightpush_publisher_mix"
  destPeerAddr string,
    "Destination peer address with peerId.", name = "dp-addr", required
  pxAddr string, "Peer exchange address with peerId.", name = "px-addr", required
  port int, "Port to listen on.", default = 50000
  numMsgs int, "Number of messages to send.", default = 1
  msgIntervalMilliseconds int,
    "Interval between messages in ms.", name = "msg-interval", default = 1000
  minMixPoolSize int, "Mix nodes required before publishing.", default = 3
  mixDisabled bool, "Do not use mix for publishing.", name = "without-mix"
  mixnodes seq[MixNodePubInfo],
    "Mix node to seed pool (multiaddr:mixPubKey).", name = "mixnode"
  mixAllowAllAddresses bool,
    "Allow mix hops at private, loopback, or circuit addresses."

{.pop.}
