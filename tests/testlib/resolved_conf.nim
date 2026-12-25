{.push raises: [].}

import results, libp2p/crypto/crypto
import
  apps/logos_delivery_node/conf/node_cli_conf,
  library/conf/json_conf,
  logos_delivery/api/conf/modes,
  logos_delivery/waku/waku_enr/capabilities,
  logos_delivery/conf/kernel_conf

export kernel_conf, node_cli_conf, json_conf

proc resolveAll*(k: KernelConf): Result[KernelConf, string] =
  ## `k` as the kernel reads it: validated, with the node key set.
  var conf = k
  conf.nodeConf.ensureNodeKey(crypto.newRng()).isOkOr:
    return err("could not set the node key: " & error)
  conf.validate().isOkOr:
    return err("invalid kernel config: " & error)
  return ok(conf)

proc resolveAll*(opts: NodeCliOptions): Result[KernelConf, string] =
  let res = opts.resolveNodeCliOptions().valueOr:
    return err("could not resolve the kernel config: " & error)
  return res.conf.resolveAll()

proc resolveAll*(
    opts: LibraryOptions, mode = Opt.none(LogosDeliveryMode)
): Result[KernelConf, string] =
  let res = opts.resolveLibraryOptions(mode = mode).valueOr:
    return err("could not resolve the kernel config: " & error)
  return res.conf.resolveAll()

proc withCapabilities*(k: KernelConf, flags: CapabilitiesBitfield): KernelConf =
  ## `k` running the protocols whose capabilities `flags` lists.
  var conf = k
  conf.protocolsConf.relay = flags.supportsCapability(Capabilities.Relay)
  conf.protocolsConf.lightpush.enabled =
    flags.supportsCapability(Capabilities.Lightpush)
  conf.protocolsConf.filter.enabled = flags.supportsCapability(Capabilities.Filter)
  conf.protocolsConf.store.enabled = flags.supportsCapability(Capabilities.Store)
  conf.protocolsConf.store.sync =
    if flags.supportsCapability(Capabilities.Sync):
      Opt.some(StoreSyncConf(rangeSec: 3600, intervalSec: 300, relayJitterSec: 20))
    else:
      Opt.none(StoreSyncConf)
  conf.protocolsConf.mix.enabled = flags.supportsCapability(Capabilities.Mix)
  return conf

{.pop.}
