{.used.}

import chronos, results, testutils/unittests, libp2p/stream/connection
import logos_delivery/waku/waku_core/rpc_exchange

type
  StalledWriteConnectionRef = ref object of Connection
    writeCancelled: bool

  StalledReadConnectionRef = ref object of Connection
    readStarted: bool

method write(
    s: StalledWriteConnectionRef, msg: sink seq[byte]
): Future[void] {.async: (raises: [CancelledError, LPStreamError]).} =
  try:
    await sleepAsync(chronos.seconds(30))
  except CancelledError as exc:
    s.writeCancelled = true
    raise exc

method write(
    s: StalledReadConnectionRef, msg: sink seq[byte]
): Future[void] {.async: (raises: [CancelledError, LPStreamError]).} =
  return

method readOnce(
    s: StalledReadConnectionRef, pbytes: pointer, nbytes: int
): Future[int] {.async: (raises: [CancelledError, LPStreamError]).} =
  s.readStarted = true
  await sleepAsync(chronos.seconds(30))
  return 0

suite "RpcExchange":
  asyncTest "RpcBudget handles default, infinite, expired, and finite deadlines":
    let defaultBudget = RpcBudget.init(Opt.none(Duration), chronos.seconds(5))
    check:
      defaultBudget.remainingForDial(chronos.seconds(10)) ==
        Opt.some(chronos.seconds(10))
      defaultBudget.remainingForRpc() == chronos.seconds(5)
      not defaultBudget.expired()

    let infBudget = RpcBudget.init(Opt.some(InfiniteDuration), chronos.seconds(5))
    check:
      infBudget.remainingForDial(chronos.seconds(10)) == Opt.some(InfiniteDuration)
      infBudget.remainingForRpc() == InfiniteDuration
      not infBudget.expired()

    let zeroBudget = RpcBudget.init(Opt.some(ZeroDuration), chronos.seconds(5))
    check:
      zeroBudget.remainingForDial(chronos.seconds(10)).isNone()
      zeroBudget.remainingForRpc() == ZeroDuration
      zeroBudget.expired()

    let finiteBudget =
      RpcBudget.init(Opt.some(chronos.milliseconds(40)), chronos.seconds(5))
    check:
      finiteBudget.remainingForDial(chronos.seconds(10)).isSome()
      finiteBudget.remainingForRpc() > ZeroDuration
      not finiteBudget.expired()
    await sleepAsync(chronos.milliseconds(60))
    check:
      finiteBudget.remainingForDial(chronos.seconds(10)).isNone()
      finiteBudget.remainingForRpc() == ZeroDuration
      finiteBudget.expired()

  asyncTest "exchangeRpc returns TimedOutBeforeWrite without touching stream when timeout <= 0":
    let conn = StalledWriteConnectionRef()
    let res = await exchangeRpc(Connection(conn), @[1'u8, 2'u8], 64, ZeroDuration)
    check:
      not conn.writeCancelled
      res.isErr()
      res.error.kind == RpcExchangeErrorKind.TimedOutBeforeWrite

  asyncTest "exchangeRpc ends stalled write with WriteTimedOut and stalled read with ReadTimedOut":
    let writeConn = StalledWriteConnectionRef()
    let writeRes = await exchangeRpc(
      Connection(writeConn), @[1'u8, 2'u8], 64, chronos.milliseconds(50)
    )
    check:
      writeConn.writeCancelled
      writeRes.isErr()
      writeRes.error.kind == RpcExchangeErrorKind.WriteTimedOut

    let readConn = StalledReadConnectionRef()
    let readRes = await exchangeRpc(
      Connection(readConn), @[1'u8, 2'u8], 64, chronos.milliseconds(50)
    )
    check:
      readConn.readStarted
      readRes.isErr()
      readRes.error.kind == RpcExchangeErrorKind.ReadTimedOut

  asyncTest "finishStream resets on non-graceful teardown and bounds closeWithEOF wait":
    let nonGraceful = StalledReadConnectionRef()
    nonGraceful.initStream()
    await finishStream(Connection(nonGraceful), graceful = false)
    check:
      nonGraceful.isClosed
      nonGraceful.wasResetLocally()

    let stalledEof = StalledReadConnectionRef()
    stalledEof.initStream()
    check await finishStream(Connection(stalledEof), graceful = true).withTimeout(
      CloseWithEofTimeout + chronos.seconds(2)
    )
    check stalledEof.isClosed
