# Configure circuit relay

Public core nodes run the libp2p circuit-relay v2 hop server (`/libp2p/circuit/relay/0.2.0/hop`) by default so nodes behind NAT can reserve relay slots and receive inbound connections.

## When the hop server runs

The hop server only runs on core nodes (`--relay=true`, Core mode) when `--circuit-relay-hop` is enabled (the default) and the node is publicly reachable:

* If the node has an explicit external endpoint (`--nat=extip:...`, `--dns4-domain-name`, or a non-relay `--ext-multiaddr`), the hop server mounts at startup.
* Otherwise, the hop server stays off until AutoNAT confirms the node is reachable.
* If AutoNAT reports the node is not reachable, the hop server unmounts immediately.
* Edge nodes (`--relay=false`, Edge mode) never run the hop server.

## Configuration options

| Flag | Default | Description |
| --- | --- | --- |
| `--circuit-relay-hop` | `true` (Core) | Enable or disable the v2 hop server on reachable core nodes |
| `--circuit-relay-reservation-ttl` | `3600` (1 h) | Reservation lifetime in seconds (`61` to `86400`) |
| `--circuit-relay-limit-duration` | `120` (2 min) | Maximum lifetime of a relayed circuit in seconds |
| `--circuit-relay-limit-data` | `131072` (128 KiB) | Maximum bytes transferred per relayed circuit |
| `--circuit-relay-max-circuits` | `128` | Maximum total reservations and circuits |
| `--circuit-relay-max-circuits-per-peer` | `16` | Maximum concurrent relayed circuits per peer |
| `--circuit-relay-client` | `true` | Reserve relay slots automatically when behind NAT |
| `--circuit-relay-max-relays` | `2` | Maximum relay servers reserved simultaneously by the client |
| `--dcutr` | `true` | Enable DCUtR direct connection upgrades on all nodes |

To disable the hop server on a public core node:

```shell
logosdeliverynode --circuit-relay-hop=false
```

## Recommended limits for relays carrying Mix traffic

A single Mix Sphinx packet is 4608 bytes (plus optional RLN proof and stream framing, roughly 5 KiB on the wire). The libp2p defaults of 128 KiB and 120 s carry about 25 packets per circuit, which fits short request/response exchanges (Lightpush, Filter, Store) and DCUtR signaling, but exhausts quickly if Mix traffic stays relayed after a failed hole punch.

For public core relays expected to carry Mix traffic for NAT'd nodes:

```shell
logosdeliverynode \
  --circuit-relay-limit-duration=600 \
  --circuit-relay-limit-data=2097152 \
  --circuit-relay-max-circuits=256 \
  --circuit-relay-max-circuits-per-peer=16
```

A 2 MiB (`2097152` bytes) and 600 s circuit carries roughly 400 Sphinx packets before resetting, while bounding memory and bandwidth per relayed connection.

## Mix replies and privacy trade-offs

When a Mix sender is behind NAT (`NotReachable`), Mix prefers the node's `/p2p-circuit` address as its self-hop and refreshes it whenever reservations change or drop. Mix reuses existing libp2p connections per peer; when the last reply hop dials the sender through the circuit relay, DCUtR attempts to upgrade that connection to a direct one so subsequent packets bypass the relay. If a Mix pool hop fails to upgrade and stays relayed, the node temporarily excludes that hop from path selection while enough direct hops remain.

Using circuit relay for Mix replies carries clear privacy trade-offs:

* The relay server observes connection timing and packet volume for relayed SURB replies reaching the NAT'd sender.
* The Mix self-hop encodes a single address, so one relay server sees all relayed replies while that reservation is active.
* Packet contents remain Sphinx-encrypted, so the relay cannot read payloads or link replies to the forward path without external timing correlation.

## Metrics

Prometheus exposes server-side relay metrics from `nim-libp2p` alongside the client reservation gauge and DCUtR upgrade counters:

* `libp2p_relay_reservations_active`: active hop reservations on this server
* `libp2p_relay_reservation_attempts_total{result}`: reservation requests by outcome (`success`, `limit`, `permission_denied`, `signing_error`)
* `libp2p_relay_circuits_active`: active relayed circuits on this server
* `libp2p_relay_connections_total{result}`: circuit connect attempts by outcome
* `libp2p_relay_bytes_total{direction}`: bytes forwarded (`in`, `out`)
* `logos_delivery_circuit_relay_client_reservations`: active reservations held by this node as a client
* `logos_delivery_dcutr_punch_attempts_total{role,method}`: direct-upgrade and DCUtR punch attempts (`role`: `initiator` or `receiver`; `method`: `direct` or `dcutr`)
* `logos_delivery_dcutr_punch_results_total{role,result}`: punch outcomes (`direct_ok`, `dcutr_ok`, `skipped`, `failed`)
