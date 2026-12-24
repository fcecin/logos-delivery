## This node's RLN membership: credentials and the chain it reads.

{.push raises: [].}

import results
import logos_delivery/waku/rln/rln_evm/config
from logos_delivery/conf/conf_ontology import opt

const DefaultEthClientUrl* = "http://localhost:8540/"

type RlnConf* = object
  userMessageLimit* {.opt("User message limit for RLN membership registration.").}:
    Opt[uint64] ## Unset: the network's.
  credPath* {.opt("Path for persisting RLN relay credentials.").}: string
  credPassword* {.opt("Password for encrypting RLN credentials.").}: string
  credIndex* {.
    opt(
      "Index of the on-chain RLN commitment to use.",
      name = "membership-index",
      alias = "rlnRelayCredIndex",
    )
  .}: Opt[uint]
  ethClientUrls* {.
    opt(
      "HTTP address of an Ethereum testnet client.",
      name = "eth-client-address",
      alias = "ethClientUrls",
      tag = "eth-rpc-url",
    )
  .}: seq[string]

func creds*(self: RlnConf): Result[Opt[RlnCreds], string] =
  ## Empty: not given.
  let (path, password) = (self.credPath, self.credPassword)
  if path != "" and password != "":
    return ok(Opt.some(RlnCreds(path: path, password: password)))
  if path != "":
    return err("RLN Relay Credential Password is not specified but path is")
  if password != "":
    return err("RLN Relay Credential Path is not specified but password is")
  return ok(Opt.none(RlnCreds))

{.pop.}
