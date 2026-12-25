{.push raises: [].}

import std/[atomics, os], chronicles, chronos, system/ansi_c
import
  ./conf/node_cli_conf,
  logos_delivery/logos_delivery,
  logos_delivery/waku/common/logging,
  rest/rest_service

logScope:
  topics = "logosdeliverynode main"

const git_version* {.strdefine.} = "n/a"

# Written from signal handlers, so it must stay a lock-free atomic: nothing else
# (allocation, logging, chronos scheduling) is async-signal-safe.
var shutdownSignal: Atomic[int]

proc requestShutdown(signal: cint) {.noconv.} =
  shutdownSignal.store(int(signal))

{.pop.}

when isMainModule:
  ## Node setup happens in 6 phases:
  ## 1. Set up storage
  ## 2. Initialize node
  ## 3. Mount and initialize configured protocols
  ## 4. Start node and mounted protocols
  ## 5. Start monitoring tools and external interfaces
  ## 6. Setup graceful shutdown hooks

  const versionString = "version / git commit hash: " & git_version

  let loaded = loadNodeConf(
    commandLineParams(), readEnv = true, version = versionString, logWarnings = false
  ).valueOr:
    error "failure while loading the configuration", error = error
    quit(QuitFailure)

  case loaded.kind
  of KnobLoadKind.klHelp, KnobLoadKind.klVersion:
    echo loaded.text
    quit(QuitSuccess)
  of KnobLoadKind.klLoaded:
    discard

  let conf = loaded.conf

  ## Also called within LogosDelivery.new. The REST service needs the following
  ## line
  let logConf = conf.kernelConf.nodeConf.log
  logging.setupLog(logConf.level, logConf.format, logConf.output).isOkOr:
    error "failure while setting up logging", error = error
    quit(QuitFailure)
  logConfEntries(loaded.logs)

  # Build the layers bottom-up from the resolved per-layer config:
  #   Waku <- MessagingClient
  # `--messaging-api` mounts MessagingClient (default off: Waku only).
  var node = (waitFor LogosDelivery.new(conf)).valueOr:
    error "LogosDelivery initialization failed", error = error
    quit(QuitFailure)

  # REST is an adapter above the node (like the FFI library): it owns the HTTP
  # server and every route, and answers health probes while the node boots.
  let rest = RestService.new()
  rest.start(node).isOkOr:
    error "Starting the REST service failed", error = error
    quit(QuitFailure)

  (waitFor node.start()).isOkOr:
    error "Starting LogosDelivery failed", error = error
    quit(QuitFailure)

  rest.mount(node).isOkOr:
    error "Mounting the REST API failed", error = error
    quit(QuitFailure)

  info "Setting up shutdown hooks"
  proc handleCtrlC() {.noconv.} =
    requestShutdown(ansi_c.SIGINT)

  setControlCHook(handleCtrlC)

  when defined(posix):
    c_signal(ansi_c.SIGTERM, requestShutdown)

  # Handle SIGSEGV
  when defined(posix):
    proc handleSigsegv(signal: cint) {.noconv.} =
      # Require --debugger:native
      fatal "Shutting down after receiving SIGSEGV"

      # Not available in -d:release mode
      writeStackTrace()

      # No graceful stop: the process state is already corrupted and stopping
      # would re-enter the event loop from inside the signal handler.
      quit(QuitFailure)

    c_signal(ansi_c.SIGSEGV, handleSigsegv)

  # Polled from the dispatcher so the stop runs exactly once, outside any
  # signal handler. chronos' waitSignal is not used because signalfd needs the
  # signal blocked in every thread, and worker threads may already exist here.
  proc waitForShutdown(
      node: LogosDelivery, rest: RestService
  ) {.async: (raises: [CancelledError]).} =
    while shutdownSignal.load() == 0:
      await sleepAsync(100.milliseconds)

    notice "Shutting down after receiving signal", signal = shutdownSignal.load()
    await rest.stop(node)
    let stopRes =
      try:
        await node.stop()
      except CancelledError as e:
        raise e
      except CatchableError as e:
        Result[void, string].err(e.msg)
    stopRes.isOkOr:
      error "LogosDelivery shutdown failed", error = error
    quit(QuitSuccess)

  info "Node setup complete"

  waitFor waitForShutdown(node, rest)
