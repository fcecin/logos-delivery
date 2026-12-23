# Configure a Logos Delivery node

`logosdeliverynode` can be configured to serve the adaptive needs of different operators.

> :bulb: **Tip:** The recommended configuration method is through environment variables.

## Node configuration methods

One node can be configured using a combination of the following methods:

1. Command line options and flags
2. Environment variables
3. Configuration file (currently, only TOML format is supported)
4. Default value

Note the precedence order, each configuration mechanism overrides the configuration set by one below (e.g., _command line options_ override the configuration set by the _environment variables_ and by the _configuration file_).

### Command line options/flags

The main mechanism to configure the node is via command line options. Any configuration option provided via the command line will override any other configuration mechanism.

> :warning: `logosdeliverynode` is under heavy development. It is likely that configuration will change from one version to another.
>
> If after an upgrade, the node refuses to start, check if any of the command line configuration options provided to the node have been changed or removed.
> 
> To overcome this issue, we recommend to configure the node via environment variables.

The configuration options should be provided after the binary name as follows:

```shell
logosdeliverynode --tcp-port=65000
```

Boolean flags take `true` when passed bare (e.g. `--rest`), and are disabled with `--<flag>=false` (e.g. `--relay=false`).

In the case of using docker to run you node you should provide the commandline options after the image name as follows:

```shell
docker run wakuorg/nwaku --tcp-port=65000
```

Run `logosdeliverynode --help` to get a comprehensive list of configuration options (and its default values):

```shell
$ logosdeliverynode --help
Usage: logosdeliverynode [OPTIONS]

Precedence: CLI flags > LOGOS_DELIVERY_NODE_* env vars > --config-file TOML > preset > defaults.
Flags:
  -h, --help                        Show this help message and exit.
  -v, --version                     Show version information and exit.

Boolean flags take true when bare; pass --<flag>=false to disable.

Options:
  --config-file                     Load configuration from a TOML file (precedence: CLI > env > TOML > preset > defaults).
  --log-level                       Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL. [default: INFO]
<...>
```

Check the configuration tutorials for specific configuration use cases.

### Environment variables

The node can also be configured via environment variables. 

> :information_source: Support for configuring the node via environment variables was added in v0.13.0

The environment variable name should be prefixed by the app's name, in this case `LOGOS_DELIVERY_NODE_` followed by the commandline option in [screaming snake case](https://en.wiktionary.org/wiki/screaming_snake_case). 

For example, to set the `--tcp-port` configuration we should call `logosdeliverynode` binary as follows:

```shell
LOGOS_DELIVERY_NODE_TCP_PORT=65000 logosdeliverynode
```

In the case of using docker to run you node you should start the node using the `-e` command options:

```shell
docker run -e "LOGOS_DELIVERY_NODE_TCP_PORT=65000" wakuorg/nwaku
```

This is the second configuration method in order of precedence. Any command line configuration option will override the configuration
provided via environment variables. Repeatable options accept either a JSON array (for example `'["a", "b"]'`) or whitespace-separated values. Integer variables use decimal digits. Unrecognized `LOGOS_DELIVERY_NODE_*` variables log a warning on startup (Kubernetes service discovery variables such as `*_SERVICE_HOST`, `*_SERVICE_PORT`, and `*_PORT_*` are ignored silently).

### Configuration file

The third configuration mechanism in order of precedence is the configuration via a TOML file. The previous mechanisms take precedence over this mechanism as explained above.

The configuration file follows the [TOML](https://toml.io/en/) format:

```toml
log-level = "DEBUG"
tcp-port = 65000
```

The path to the TOML file can be specified using one of the previous configuration mechanisms:

* By passing the `--config-file` command line option:
  ```shell
  logosdeliverynode --config-file=<path-to-toml-config-file>
  ```
* By passing the path via environment variables:
  ```shell
  LOGOS_DELIVERY_NODE_CONFIG_FILE=<path-to-toml-config-file> logosdeliverynode
  ```

### Configuration default values

As usual, if no configuration option is specified by any of the previous mechanisms, the default configuration will be used.

The default configuration value is listed in the `logosdeliverynode --help` output:

```shell
$ logosdeliverynode --help
Usage: logosdeliverynode [OPTIONS]

Options:
  --config-file                     Load configuration from a TOML file (precedence: CLI > env > TOML > preset > defaults).
  --log-level                       Sets the log level: TRACE, DEBUG, INFO, NOTICE, WARN, ERROR or FATAL. [default: INFO]
  --tcp-port                        TCP listening port (0 auto-assigns; default 0 in FFI messaging mode, 60000 on CLI/kernel-only). [default: 60000]
  --websocket-port                  WebSocket listening port (0 auto-assigns; default 0 in FFI messaging mode, 8000 on CLI/kernel-only). (requires --websocket-support) [default: 8000]
<...>
```

### Flag groups

Many flags only configure a feature that another flag enables. If such a flag is set while its feature is disabled, the node starts anyway and logs one warning for that flag, e.g. `--rest-port is ignored: --rest is not enabled`. A feature enabled by `--preset` counts as enabled.

| Enabling flag | Dependent flags |
| --- | --- |
| `--store` | `--store-message-retention-policy`, `--store-message-db-url`, `--store-message-db-vacuum`, `--store-max-num-db-connections`, `--store-sync` |
| `--store-sync` | `--store-sync-interval`, `--store-sync-range`, `--store-sync-relay-jitter` |
| `--rest` | `--rest-address`, `--rest-port`, `--rest-relay-cache-capacity`, `--rest-messaging-cache-capacity`, `--rest-admin`, `--rest-allow-origin` |
| `--metrics-server` | `--metrics-server-address`, `--metrics-server-port` |
| `--discv5-discovery` | `--discv5-udp-port`, `--discv5-enr-auto-update` |
| `--websocket-support` | `--websocket-port` (`--websocket-secure-support` implies `--websocket-support`) |
| `--websocket-secure-support` | `--websocket-secure-key-path`, `--websocket-secure-cert-path` |
| `--quic-support` | `--quic-port` |
| `--mix` | `--mixkey`, `--mixnode`, `--mix-allow-all-addresses`, `--mix-key-rotation`, `--mix-rln-identifier-hex`, `--mix-rln-metadata-topic` (`--mix-rln-registry-id` fails validation if `--mix` is disabled) |
| `--enable-kad-discovery` | `--kad-bootstrap-node` (enables Kademlia without a preset), `--kad-random-lookup-interval`, `--kad-service-lookup-interval`, `--plugin-kad-discovery` |
| `--rln-relay` | `--rln-relay-cred-path`, `--rln-relay-cred-password`, `--rln-relay-eth-client-address`, `--rln-relay-eth-contract-address`, `--rln-relay-chain-id`, `--rln-relay-user-message-limit`, `--rln-relay-epoch-sec`, `--rln-relay-membership-index` |

## Configuration use cases

This is an index of tutorials explaining how to configure your `logosdeliverynode` node for different use cases.

1. [Connect to other peers](./connect.md)
2. [Configure a domain name](./configure-domain.md)
3. [Use DNS discovery to connect to existing nodes](./configure-dns-disc.md)
4. [Configure store protocol and message store](./configure-store.md)
5. [Generate and configure a node key](./configure-key.md)
6. [Configure websocket transport](./configure-websocket.md)
7. [Configure QUIC transport](./configure-quic.md)
8. [Run nwaku with rate limiting enabled](./run-with-rln.md)
9. [Run a Messaging API node](./run-messaging.md)
