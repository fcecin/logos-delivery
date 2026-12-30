# Configure circuit relay

A node behind a NAT or a firewall cannot accept connections from the Internet. A public node can relay connections to it with the libp2p circuit-relay v2 protocol.

* **Hop server**: the public node that relays connections. It serves the protocol `/libp2p/circuit/relay/0.2.0/hop`.
* **Reservation**: the permission from a hop server to get relayed connections through it. A node behind NAT asks for it.
* **Circuit**: one relayed connection between two peers.

## Common setups

### Public node

Set the public address of the node. The hop server then starts with the node, and no other flag is necessary.

For a fixed IP address:

```shell
logosdeliverynode --nat=extip:<public IP address>
```

For a domain name:

```shell
logosdeliverynode --dns4-domain-name=<domain name>
```

### Node behind NAT

A relay node, a service node or a Mix node needs no flag. The node must be connected to public nodes that run the hop server. When AutoNAT reports that the node is not reachable, the node gets a reservation on a maximum of two of these servers.

An Edge node that only sends requests opens all its connections itself, so it needs no reservation. To get reservations for such a node, set this flag:

```shell
logosdeliverynode --circuit-relay-client=true
```

## Verify the setup

1. Find the log message `Reachability changed` (level `INFO`). Its field `now` is the result of AutoNAT, which is `Reachable` or `NotReachable`. The first result can take more than one minute.
2. On a public node, find the log message `Circuit-relay hop server enabled`. If the log has `Circuit-relay hop server stays off` one minute later, set the public address of the node.
3. On a node behind NAT, get the addresses of the node with `--rest=true`:

   ```shell
   curl -s http://localhost:8645/info | jq .listenAddresses
   ```

   An announced relay route contains `/p2p-circuit`.
4. With `--metrics-server=true`, read these metrics:
   * `logos_delivery_node_reachability{reachability="Reachable"}` is `1` while the node is reachable.
   * `logos_delivery_circuit_relay_client_reservations` is the number of relays that this node has a reservation on.
   * `libp2p_relay_reservations_active` is the number of reservations that peers have on this node.
   * `libp2p_dcutr_punch_results_total` counts the results of the attempts to get a [direct connection](#direct-connections).

To examine a hop server from a different host, use [`wakucanary`](../../../apps/wakucanary/README.md) with `--protocol=circuit-relay`.

## Hop server

### When the hop server runs

The hop server runs on core nodes (`--relay=true`, Core mode) when `--circuit-relay-hop` is enabled (the default) and the node is publicly reachable:

* If the node has an explicit external endpoint (`--nat=extip:...`, `--dns4-domain-name`, or a non-relay `--ext-multiaddr`), the hop server starts with the node. It stays enabled when AutoNAT reports that the node is not reachable. The node then logs the notice `Configured external address reported unreachable by AutoNAT`, and a Mix node withdraws its Mix advert until AutoNAT reports that the node is reachable. If you see the notice, check your firewall and your port mapping. A healthy node with more than one public address can also log it, because AutoNAT v1 tests only the address that the outbound connections use.
* Otherwise, the hop server runs while AutoNAT reports that the node is reachable and the node announces a public IP address or a domain name. If the node has no such address for one continuous minute, it logs `Circuit-relay hop server stays off until this node announces a public address or a DNS name`. A node that listens only on loopback can serve peers on the same host without a public address.
* Edge nodes (`--relay=false`, Edge mode) never run the hop server.

A node with an explicit external endpoint does not wait for AutoNAT. It also announces its configured addresses when AutoNAT reports that they are not reachable. Thus, set the public address on each public node of a fleet.

### How AutoNAT tests a node

AutoNAT asks connected peers to dial the node back. Each node runs an AutoNAT v1 server and an AutoNAT v2 server, which answer these requests from its peers.

Each 30 seconds, a node asks peers that it dialed and that did not dial the node. It asks no peer while it has fewer than two free incoming connections (AutoNAT v2 needs one more free incoming connection for each extra parallel dial-back). It uses the two versions of AutoNAT as follows.

* **AutoNAT v2** starts when two eligible outbound peers support it, and stops if fewer than two remain eligible for 5 seconds. The peers on one public IPv4 address, or in one public IPv6 `/56` network, count as one peer. It asks up to two peers at the same time, and two of them must give the same answer so one peer cannot change the result.
* **AutoNAT v1** runs before AutoNAT v2 starts, and resumes when AutoNAT v2 stops. While AutoNAT v2 runs, AutoNAT v1 pauses. When AutoNAT v2 stops, its last result stays until AutoNAT v1 has a result. AutoNAT v1 reports a result only when its last three answers are equal. While they are different, the last result stays. In each check, it takes a maximum of three answers, and one answer from each public IP address (for IPv6, from each `/56` network). If all the peers of the node are on one or two public IP addresses, the three answers come from more than one check, so one IP address can cause the result. Connect the node to peers on three or more public IP addresses.

After AutoNAT v2 confirms an address of the node, two checks in a row must fail before it reports the address as unreachable. One failed check does not stop the hop server.

On a node that uses AutoNAT v1 and has only an address learned from its peers, with no configured external address and no port mapping, one AutoNAT v1 answer that disagrees withdraws that address and stops the hop server until the next check that succeeds.

Both AutoNAT v1 and AutoNAT v2 ignore a peer that the node dialed at a private IP address, for example a peer in the local network (LAN). Such a peer is on the same side of the NAT, so its answer can be false, and a node that has only peers with private IP addresses gets no result. Both versions also ignore a peer that has a relayed connection to the node.

AutoNAT v1 also ignores a peer with a QUIC connection or with a TCP connection from the listen port of the node. So AutoNAT v1 needs peers that are connected over TCP to a public IP address. QUIC is enabled by default, and a node that has only QUIC connections gets no result from AutoNAT v1.

AutoNAT v2 tests each address separately. It prefers peers without a QUIC or listen-port TCP pinhole first, and falls back to pinhole peers only when no other eligible peer is available.

If you do not configure an external address, the node learns its public address from its peers. AutoNAT v2 tests this address only after at least four peers with different IP addresses report it.

A node that has outbound connected peers and no result 90 seconds after its start logs one notice, `AutoNAT has no result yet`. Until AutoNAT has a result, a node without an external endpoint does not run the hop server. To run the hop server, connect the node to more peers, or set its external endpoint.

### Hop server options

| Flag | Default | Description |
| --- | --- | --- |
| `--circuit-relay-hop` | `true` (Core) | Enable or disable the v2 hop server on reachable core nodes |
| `--circuit-relay-reservation-ttl` | `3600` (1 h) | Reservation lifetime in seconds (`90` to `86400`) |
| `--circuit-relay-limit-duration` | `120` (2 min) | Maximum lifetime of a circuit in seconds |
| `--circuit-relay-limit-data` | `262144` (256 KiB) | Maximum bytes forwarded in each direction during the life of a circuit |
| `--circuit-relay-max-circuits` | `128` | Maximum concurrent reservations and maximum concurrent active circuits |
| `--circuit-relay-max-circuits-per-peer` | `16` | Maximum concurrent circuits of one peer. If `--circuit-relay-max-circuits` is less than `16`, the default is that value |

With the default options, a relay gives a maximum of 16 circuits to each peer. With the default `--max-connections` (`150`), approximately 50 peers can have a reservation before the node starts to close its other inbound relay peers. Refer to [Capacity](#capacity) before you change `--circuit-relay-max-circuits`.

To disable the hop server on a public core node:

```shell
logosdeliverynode --circuit-relay-hop=false
```

### Capacity

* By default, each node behind NAT gets a reservation on two relays. The hop servers of a network must thus accept two reservations for each of these nodes.
* A reservation ends when its peer disconnects. The relay needs one open connection for each reservation, and `--max-connections` (default `150`) also limits the reservations. When `--max-connections` is `20` or more, the node reserves 20% of `--max-connections` (`30` of `150` by default) for outbound connections so inbound peers cannot starve outbound dials. If you increase `--circuit-relay-max-circuits`, also increase `--max-connections`.
* The node keeps the connection of a peer that has a reservation when it closes idle or excess relay peers.
* `--circuit-relay-max-circuits` limits both concurrent reservations and concurrent active circuits. The relay checks it on each new reservation (not on renewal) and on each new circuit.
* Each circuit also uses one hop stream. The maximum number of open hop streams is two times `--circuit-relay-max-circuits`, or `64` if that is more.
* A peer that has a reservation and uses GossipSub is also an inbound relay peer. With the default `--relay-service-ratio`, the target for inbound relay peers is one third of `--max-connections` (`50` of `150`). When the peers with reservations fill this target, the node closes its other inbound relay peers, so set `--max-connections` to more than three times the number of reservations that you expect.
* `--ip-colocation-limit` (default `5`) also applies to the peers that have a reservation, grouping IPv4 peers by address and IPv6 peers by `/56` prefix. When more peers share one group, the relay skips peers with active Store requests and closes the oldest eligible connections. Their reservations end. Increase this limit if many nodes share one public IPv4 address or IPv6 `/56` prefix.
* A circuit counts against `--circuit-relay-max-circuits-per-peer` for both of its peers.
* A node behind NAT accepts a maximum of 32 open circuits from each of its relays. With the default `--circuit-relay-max-relays=2`, the maximum is 64 in total. With four or more relays, the maximum is 128. A relay with the default options has a lower limit, which is 16 circuits for each peer.
* When a circuit reaches its duration or data limit, the relay resets it, and the peers must open a new one.

### Limits for relays that carry Mix traffic

A Mix Sphinx packet is 4608 bytes, and approximately 5 KiB on the wire with the framing and an optional RLN proof. With the default limits, a circuit carries approximately 50 packets in each direction. That is sufficient for short request and response exchanges (Lightpush, Store), but not for continuous Mix traffic.

When a circuit reaches a limit, its streams close. A Filter subscription can remain active, and the server can open a new push stream. Check the subscription status before you subscribe again.

On public core nodes that relay Mix traffic for nodes behind NAT, set higher limits:

```shell
logosdeliverynode \
  --max-connections=900 \
  --circuit-relay-limit-duration=600 \
  --circuit-relay-limit-data=2097152 \
  --circuit-relay-max-circuits=256 \
  --circuit-relay-max-circuits-per-peer=32
```

With 2 MiB (`2097152` bytes) in each direction, a circuit carries approximately 400 packets each way. With 900 connections, the target for inbound relay peers is 300, which is more than the 256 reservations. Make sure that the process can open more files than this number of connections (`ulimit -n`).

## Relay client

### When a node uses relays

When AutoNAT reports that a node without an explicit external endpoint is unreachable, the relay client requests reservations from connected peers that run the hop server. When it loses a relay, it looks for another one.

A relay gives its addresses with the reservation. The node uses only the addresses that contain the peer ID of this relay and no other relay. If the relay has a public IP address, the node uses only its public IP addresses and its domain names.

The default of `--circuit-relay-client` is different for each role:

* `true` for a node that serves relay, store, filter or lightpush. Other peers connect to this node.
* `true` for a node with `--mix`. Other nodes send the Mix replies to this node.
* `false` for all other nodes, for example an Edge node that only sends requests. Such a node opens all its connections itself.

A node with an explicit external endpoint skips reservations even with `--circuit-relay-client=true`. It can still dial other nodes through relays. Setting a route with `--ext-multiaddr=.../p2p/<relay>/p2p-circuit` does not reserve a place on that relay. The node announces the route and accepts inbound circuits through that relay only while it holds a reservation there.

### Relay client options

| Flag | Default | Description |
| --- | --- | --- |
| `--circuit-relay-client` | See above | Request reservations when AutoNAT reports the node unreachable and it has no explicit external endpoint |
| `--circuit-relay-max-relays` | `2` | Maximum relays that the node has a reservation on at the same time |

### Published addresses

A node that is not reachable publishes only the routes over its relays, when it has a reservation. It does this in its ENR, in its Kademlia service records and in its Rendezvous record. Thus, other peers do not dial a direct address that does not work.

* The records have a maximum of two routes for each relay, and a maximum of four routes in total, preferring announced literal public IP addresses ahead of DNS names and interleaving distinct relays. If a node has more than four relays, some of them have no route in the records. These limits do not apply to relay routes that you set with `--ext-multiaddr`.
* An ENR has a maximum of 300 bytes. If there is not sufficient space for all the routes, the ENR has only the first ones. If there is no space for one route, the ENR keeps the direct addresses.
* An ENR with only relay routes has no `tcp` port. It has an `ip` only if discv5 found the external address of the node, which `--discv5-enr-auto-update` permits. That `ip` is for discv5 (UDP) only. A TCP connection to it does not work.
* `nim-libp2p` also publishes a Kademlia record under the peer ID of the node. After the node advertises itself, this is its service record, with the same addresses. Before that, and on a node that serves no protocol (for example an Edge node with `--mix`), the record has all the announced addresses. These can include direct addresses that do not work.
* A Kademlia registrar keeps a record until it expires, so a lookup can return the old addresses of a node for up to 15 minutes after they change.

## Direct connections

Two peers that are connected over a relay can change to a direct connection with the libp2p DCUtR protocol (`/libp2p/dcutr`). The limits of the circuit do not apply to a direct connection, and the relay has less work.

The peer that accepted the relayed connection starts the change:

1. It dials the public IP addresses that it knows for the other peer. It never dials a domain name.
2. If that does not work, the two peers exchange addresses over the relay. Then they dial each other at the same time (a hole punch).

Both peers dial and send only globally routable direct IP addresses with non-zero ports. Neither peer sends private, loopback, multicast, or reserved IP addresses or domain names. With `--quic-support=false`, a node dials no QUIC address.

After a direct connection opens, the node waits 2 seconds, then allows up to 120 more seconds for Identify and active Store requests to finish. If the direct connection stays open, the node closes the relayed connection when both finish or the timeout expires. A Store request still in progress can then fail. If the direct connection drops first, the node keeps the relayed connection.

For a hole punch, the node first tries confirmed public addresses. It can also use an announced public address, including one from a port mapping. Neither requires four peer reports. For an address learned from observations, four peers must report the same IP address and port. As a last resort, the node can pair an IP address reported by four peers with its listen port. Peers with the same IPv4 address or in the same IPv6 `/56` network count as one peer.

A TCP hole punch needs connections that the node dialed from its listen port. Earlier connections from other ports do not help. Until the node has enough connections from its listen port, its hole punches normally have the result `skipped`.

| Flag | Default | Description |
| --- | --- | --- |
| `--dcutr` | `true` | Enable or disable direct connection upgrades with DCUtR |

With DCUtR enabled, a node without an explicit external endpoint dials from its TCP listen port while AutoNAT reports `NotReachable`. If the operating system refuses that port, the node falls back to a free port. With an explicit external endpoint or `--dcutr=false`, the operating system chooses a free port.

AutoNAT v1 cannot test a TCP address with a peer that the node dialed from its listen port. So a node with `--quic-support=false` that has fewer than two AutoNAT v2 peers can keep a `NotReachable` result after you open a port in the router or firewall. Restart such a node so AutoNAT v1 tests it again. AutoNAT v2 falls back to pinhole peers when no other eligible peer is available.

## Limits of relayed connections

* GossipSub sends messages continuously, so it quickly uses all the data of a circuit. Thus, a node does not dial relay routes to find GossipSub peers. For GossipSub, a node behind NAT needs direct connections: the connections that it opens itself, or the connections that DCUtR makes.
* DCUtR uses only public IP addresses. Two nodes behind the same NAT frequently cannot connect to their own public address, and then they stay on circuits.
* A public node with `--dns4-domain-name` announces only its domain name. Thus, its connection to a node behind NAT can stay on a circuit. To permit a direct connection, also announce the IP address of the node: `--ext-multiaddr=/ip4/<public IP address>/tcp/<port>`.

## Mix replies

A node that sends a request with Mix includes an address for replies. When AutoNAT reports `NotReachable` and the node has no explicit external endpoint, it prefers a relay route.

* Mix considers only routes through relays where the node has a current reservation. It tries up to 8 ranked routes, taking turns across connected relays. It then tries any remaining eligible routes from `--ext-multiaddr` in configuration order. Those extra routes do not count toward the limit of 8.
* Mix supports IPv4 addresses with TCP or QUIC-v1. It prefers TCP because some Mix nodes run without QUIC. It resolves a relay's `/dns` or `/dns4` name to IPv4 and rejects `/dnsaddr` and `/dns6`. Private answers require `--mix-allow-all-addresses`.
* Mix supports only relays with a secp256k1 peer ID, which starts with `16Uiu2`. Each `logos-delivery` node has such an ID. A different libp2p relay can have an Ed25519 ID, which starts with `12D3KooW`. Mix cannot use that relay.
* On a public network, Mix refuses private direct addresses. Without a public address or a usable relay route, the node cannot report Mix ready. A node waiting for its first AutoNAT result logs no warning about missing relay routes.
* When the node needs a relay and has no route for one minute, it logs `Mix replies to this node can fail` with a reason starting with `Mix has no relay route for its replies`. With `--circuit-relay-client=false`, the warning is immediate. Enable the client and connect the node to a public hop server.
* If the node needs a relay and none of its reserved routes work with Mix, it immediately logs `Mix replies to this node can fail` with a reason starting with `Mix cannot use a relay route for its replies`. If a DNS lookup failed or returned no acceptable address, the node retries every minute until it finds a route. If a later candidate succeeds, the failed lookup causes no warning or periodic retry.
* The node logs each warning reason one time. After Mix uses a relay route again, a new loss of the route can cause a new warning.
* The last Mix node of the reply route opens a circuit to the node, so the limits of the relay also apply to the replies. See [Limits for relays that carry Mix traffic](#limits-for-relays-that-carry-mix-traffic).

## Privacy

* A relay sees which peers connect over it, when they connect, and how much data they send. It cannot read the data, because the two peers encrypt it.
* A peer that connects over a relay can find the public address of the node. DCUtR sends this address before the hole punch, so the peer has it also when the hole punch does not work. With `--dcutr=false`, the node does not use DCUtR on its relayed connections.
* `--dcutr=false` does not hide the public address of the node. Each peer that the node dials directly sees this address, for example a GossipSub peer or a relay.
* Identify also sends the addresses of a node to each connected peer.
* A public Mix node also runs the hop server by default. Thus, the relay of a node can also be a hop on the Mix paths of that node. The operator of the relay then sees more of the traffic. To keep the two functions on different nodes, set `--circuit-relay-hop=false` on the Mix nodes.
* For Mix replies, the relay sees the last Mix node of the reply route. It does not see the node that sends the reply.
* The last Mix node of a reply route is also a peer that connects over the relay. With DCUtR, it can find the public address of the node that gets the reply.

## Upgrade a network

Nodes of older releases can dial a relay route only if they are relay clients. Upgrade the nodes in this sequence:

1. Upgrade the public nodes. These nodes then run the hop server and can dial relay routes.
2. Upgrade the nodes behind NAT. These nodes then publish their relay routes.

In older releases, each node that is not a relay client runs the hop server. After the upgrade, an Edge node does not run it. A core node runs it only under the conditions in [When the hop server runs](#when-the-hop-server-runs). A peer that used such a node as its relay must use a different relay.

## Monitoring

`logos_delivery_node_reachability` is a gauge that shows the reachability that the node uses. It has the label `reachability` (`Unknown`, `NotReachable` or `Reachable`). The value is `1` for the present reachability, and `0` for the others.

The Grafana dashboards of this project show `libp2p_autonat_reachability_confidence`. This gauge has only the result of AutoNAT v1, which can be different from the reachability that the node uses.

`nim-libp2p` exports these Prometheus metrics for the hop server and for direct connections:

| Metric | Type | Description |
| --- | --- | --- |
| `libp2p_relay_reservations_active` | gauge | Reservations that peers have now |
| `libp2p_relay_reservation_attempts_total` | counter | Reservation requests, by `result` |
| `libp2p_relay_circuits_active` | gauge | Circuits that are open now |
| `libp2p_relay_connections_total` | counter | Circuit requests, by `result` |
| `libp2p_relay_bytes_total` | counter | Bytes that the hop server forwarded, by `direction` |
| `libp2p_dcutr_punch_attempts_total` | counter | Attempts to get a direct connection, by `role` and `method` |
| `libp2p_dcutr_punch_results_total` | counter | Results of these attempts, by `role`, `method` and `result` |

A `result` of `limit` on relay counters shows that the hop server refused a request because of its limits.

`logos-delivery` exports this Prometheus metric for the relay client:

| Metric | Type | Description |
| --- | --- | --- |
| `logos_delivery_circuit_relay_client_reservations` | gauge | Relays that this node has a reservation on now |

* `role`: `initiator` or `receiver`.
* `method`: `direct` for a dial, `dcutr` for a hole punch.
* `result`: `ok`, `failed` or `skipped`.

Only a hole punch can be `skipped`. This occurs when one of the two peers has no public address to dial. An attempt that the node cancels has no result, for example when the node stops.

The node does not show if the connection to a peer is relayed or direct. These counters are the only sign of it.

`nim-libp2p` logs these warnings for the relay client, with the topic `libp2p auto-relay`:

| Message | Meaning |
| --- | --- |
| `Relay reservation lifetime too short` | The relay gave a reservation of 60 seconds or less, and the node does not use it. |
| `Relay reservation task failed` | The node did not get or renew a reservation. For example, the relay accepts no more reservations, or it gave no address that the node can use. The node tries again after 5 seconds. |
| `Last usable relay reservation lost` | The node has no reservation on a relay. Other peers cannot connect to it until it gets a new reservation. |
