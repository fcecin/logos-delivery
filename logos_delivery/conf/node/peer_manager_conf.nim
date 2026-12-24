## How many peers this node keeps, and of which kind.

{.push raises: [].}

from logos_delivery/conf/conf_ontology import opt

type PeerManagerConf* = object
  maxConnections* {.opt("Maximum allowed number of libp2p connections.").}: int = 150
  relayServiceRatio* {.opt("Percentage ratio of relay peers to service peers.").}:
    string = "50:50"
  colocationLimit* {.
    opt(
      "Maximum allowed peers from the same IP (0 disables).",
      name = "ip-colocation-limit",
      alias = "colocationLimit",
    )
  .}: int = 5
  relayShardedPeerManagement* {.
    opt(
      "Enable shard-aware peer manager for relay protocol.",
      name = "relay-shard-manager",
      alias = "relayShardedPeerManagement",
    )
  .}: bool
  peerPersistence* {.opt("Enable peer persistence.").}: bool

{.pop.}
