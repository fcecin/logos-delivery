{.push raises: [].}

import chronicles, chronos, results, libp2p/stream/connection

logScope:
  topics = "waku core rpc_exchange"

const CloseWithEofTimeout* = chronos.seconds(1)
  ## Bounds `closeWithEOF` after a decoded reply so a peer that omits FIN cannot
  ## stall stream teardown until libp2p's ~10 min idle reset.

type
  RpcBudgetKind {.pure.} = enum
    Default
    Infinite
    Deadline
    Expired

  RpcBudget* = object
    ## Single-deadline budget shared across dial and RPC exchange when `timeout`
    ## is finite; `none` uses `defaultDialTimeout` for dial and `defaultRpcTimeout`
    ## for the exchange; `InfiniteDuration` leaves both unbounded.
    kind: RpcBudgetKind
    deadline: Moment
    defaultRpcTimeout: Duration

  RpcExchangeErrorKind* {.pure.} = enum
    TimedOutBeforeWrite
      ## Deadline expired (or configured timeout <= 0) before any byte was written.
    WriteTimedOut
    WriteFailed
    ReadTimedOut
    ReadFailed

  RpcExchangeError* = object
    kind*: RpcExchangeErrorKind
    detail*: string

proc init*(T: type RpcBudget, timeout: Opt[Duration], defaultRpcTimeout: Duration): T =
  if timeout.isNone():
    return RpcBudget(kind: RpcBudgetKind.Default, defaultRpcTimeout: defaultRpcTimeout)
  let limit = timeout.get()
  if limit == InfiniteDuration:
    return RpcBudget(kind: RpcBudgetKind.Infinite)
  if limit <= ZeroDuration:
    return RpcBudget(kind: RpcBudgetKind.Expired)
  return RpcBudget(kind: RpcBudgetKind.Deadline, deadline: Moment.now() + limit)

proc remainingForDial*(budget: RpcBudget, defaultDialTimeout: Duration): Opt[Duration] =
  ## Remaining time for dialing a peer, or `none` when an explicit deadline has
  ## already expired (`timeout <= ZeroDuration`).
  case budget.kind
  of RpcBudgetKind.Default:
    return Opt.some(defaultDialTimeout)
  of RpcBudgetKind.Infinite:
    return Opt.some(InfiniteDuration)
  of RpcBudgetKind.Expired:
    return Opt.none(Duration)
  of RpcBudgetKind.Deadline:
    let now = Moment.now()
    if now >= budget.deadline:
      return Opt.none(Duration)
    return Opt.some(budget.deadline - now)

proc expired*(budget: RpcBudget): bool =
  ## True when an explicit caller deadline has elapsed.
  case budget.kind
  of RpcBudgetKind.Default, RpcBudgetKind.Infinite:
    return false
  of RpcBudgetKind.Expired:
    return true
  of RpcBudgetKind.Deadline:
    return Moment.now() >= budget.deadline

proc remainingForRpc*(budget: RpcBudget): Duration =
  ## Time budget for writing the request and reading the reply on an open stream.
  case budget.kind
  of RpcBudgetKind.Default:
    return budget.defaultRpcTimeout
  of RpcBudgetKind.Infinite:
    return InfiniteDuration
  of RpcBudgetKind.Expired:
    return ZeroDuration
  of RpcBudgetKind.Deadline:
    let now = Moment.now()
    if now >= budget.deadline:
      return ZeroDuration
    return budget.deadline - now

proc exchangeRpc*(
    conn: Connection, payload: seq[byte], maxResponseSize: int, timeout: Duration
): Future[Result[seq[byte], RpcExchangeError]] {.async: (raises: [CancelledError]).} =
  ## Writes `payload` and reads a length-prefixed reply within `timeout`.
  ## Returns `TimedOutBeforeWrite` without touching the stream when `timeout <= ZeroDuration`.
  if timeout <= ZeroDuration:
    return err(
      RpcExchangeError(
        kind: RpcExchangeErrorKind.TimedOutBeforeWrite,
        detail: "budget expired before write",
      )
    )

  var requestWritten = false
  proc exchange(): Future[seq[byte]] {.
      async: (raises: [CancelledError, LPStreamError])
  .} =
    await conn.writeLP(payload)
    requestWritten = true
    return await conn.readLp(maxResponseSize)

  try:
    return ok(await exchange().wait(timeout))
  except AsyncTimeoutError as exc:
    let kind =
      if requestWritten:
        RpcExchangeErrorKind.ReadTimedOut
      else:
        RpcExchangeErrorKind.WriteTimedOut
    return err(RpcExchangeError(kind: kind, detail: exc.msg))
  except LPStreamError as exc:
    let kind =
      if requestWritten:
        RpcExchangeErrorKind.ReadFailed
      else:
        RpcExchangeErrorKind.WriteFailed
    return err(RpcExchangeError(kind: kind, detail: exc.msg))

proc finishStream*(
    conn: Connection, graceful: bool
): Future[void] {.async: (raises: []).} =
  ## Closes `conn` gracefully after a decoded reply (waiting at most
  ## `CloseWithEofTimeout` for remote EOF), or resets it immediately when no
  ## valid reply was received.
  if graceful:
    try:
      if not await conn.closeWithEOF().withTimeout(CloseWithEofTimeout):
        trace "Stream closeWithEOF timed out", timeout = CloseWithEofTimeout
    except CancelledError:
      discard
    if not conn.isClosed:
      await conn.reset()
    return
  await conn.reset()
