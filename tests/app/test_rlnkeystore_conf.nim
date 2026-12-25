{.used.}

import std/[os, strutils], testutils/unittests, results

import ../../apps/rlnkeystore/rlnkeystore

template withCleanRlnEnv(body: untyped) =
  block:
    var saved: seq[tuple[envKey, envVal: string]]
    for k, v in envPairs():
      let uk = k.toUpperAscii()
      if uk.startsWith("RLNKEYSTORE_") or uk.startsWith("LOGOS_DELIVERY_NODE_"):
        saved.add((k, v))
    for (k, _) in saved:
      delEnv(k)
    defer:
      var toDelete: seq[string]
      for k, _ in envPairs():
        let uk = k.toUpperAscii()
        if uk.startsWith("RLNKEYSTORE_") or uk.startsWith("LOGOS_DELIVERY_NODE_"):
          toDelete.add(k)
      for k in toDelete:
        delEnv(k)
      for (k, v) in saved:
        putEnv(k, v)
    body

suite "rlnkeystore config - former generateRlnKeystore options":
  test "accepts the node options the subcommand accepted":
    withCleanRlnEnv:
      let conf = RlnKeystoreConf.loadConf(
        cmdLine = @[
          "--rln-relay-epoch-sec=600", "--max-msg-size=1KiB",
          "--rln-relay-cred-path=/cli",
        ]
      ).valueOr:
        raiseAssert error

      check:
        conf.rlnRelayCredPath == "/cli"
        conf.rlnEpochSizeSec == Opt.some(600'u64)
        conf.maxMessageSize == "1KiB"

  test "reads a node TOML config file, command line first":
    withCleanRlnEnv:
      let path =
        getTempDir() / ("rlnkeystore_conf_test_" & $getCurrentProcessId() & ".toml")
      writeFile(
        path,
        "tcp-port = 60001\ncluster-id = 1\n" &
          "rln-relay-cred-path = \"/file\"\nrln-relay-cred-password = \"secret\"\n",
      )
      defer:
        removeFile(path)

      let fromFile = RlnKeystoreConf.loadConf(cmdLine = @["--config-file=" & path]).valueOr:
        raiseAssert error
      let overridden = RlnKeystoreConf.loadConf(
        cmdLine = @["--config-file=" & path, "--rln-relay-cred-path=/cli"]
      ).valueOr:
        raiseAssert error

      check:
        fromFile.rlnRelayCredPath == "/file"
        fromFile.rlnRelayCredPassword.reveal() == "secret"
        overridden.rlnRelayCredPath == "/cli"
        overridden.rlnRelayCredPassword.reveal() == "secret"

  test "reads LOGOS_DELIVERY_NODE_ variables, RLNKEYSTORE_ first":
    withCleanRlnEnv:
      putEnv("LOGOS_DELIVERY_NODE_RLN_RELAY_CRED_PATH", "/node")
      putEnv("LOGOS_DELIVERY_NODE_RLN_RELAY_CRED_PASSWORD", "node-secret")

      let fromNode = RlnKeystoreConf.loadConf(cmdLine = @[]).valueOr:
        raiseAssert error

      putEnv("RLNKEYSTORE_RLN_RELAY_CRED_PATH", "/tool")
      let fromBoth = RlnKeystoreConf.loadConf(cmdLine = @[]).valueOr:
        raiseAssert error

      check:
        fromNode.rlnRelayCredPath == "/node"
        fromNode.rlnRelayCredPassword.reveal() == "node-secret"
        fromBoth.rlnRelayCredPath == "/tool"
        fromBoth.rlnRelayCredPassword.reveal() == "node-secret"
