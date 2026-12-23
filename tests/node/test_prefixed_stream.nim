{.used.}

import chronos, metrics, testutils/unittests
import libp2p/stream/bridgestream
import logos_delivery/waku/node/prefixed_stream

proc prefixedStreamResets(): float64 =
  {.cast(gcsafe).}:
    try:
      return libp2p_stream_resets.value(["PrefixedStream", "in"])
    except KeyError:
      return 0.0

procSuite "Prefixed Stream":
  asyncTest "reads return the prefix and then the wrapped stream":
    let (local, remote) = bridgedConnections()
    let stream = PrefixedStream.new(local, @[byte(1), 2, 3])
    defer:
      await stream.close()

    await remote.write(@[byte(4), 5])
    var bytes: array[5, byte]
    await stream.readExactly(addr bytes[0], bytes.len)
    check bytes == [byte(1), 2, 3, 4, 5]

  asyncTest "a message that was read can be read again":
    let (local, remote) = bridgedConnections()
    await remote.writeLp(@[byte(7), 8, 9])
    let message = await local.readLp(1024)
    let stream = PrefixedStream.new(local, encodePrefixedLp(message))
    defer:
      await stream.close()

    let again = await stream.readLp(1024)
    check again == @[byte(7), 8, 9]

  asyncTest "an observer gets each write and the wrapped stream gets it too":
    let (local, remote) = bridgedConnections()
    var observed: seq[seq[byte]]
    let stream = PrefixedStream.new(
      local,
      @[],
      onWrite = proc(data: openArray[byte]) {.gcsafe, raises: [].} =
        observed.add(@data),
    )
    defer:
      await stream.close()

    let messages = @[@[byte(1), 2], @[byte(3)]]
    var received: seq[seq[byte]]
    for message in messages:
      await stream.write(message)
      var bytes = newSeq[byte](message.len)
      await remote.readExactly(addr bytes[0], bytes.len)
      received.add(bytes)
    check:
      observed == messages
      received == messages

  asyncTest "a filter changes the first message and nothing after it":
    let (local, remote) = bridgedConnections()
    let stream = PrefixedStream.new(
      local,
      @[],
      onFirstMessage = proc(message: seq[byte]): seq[byte] {.gcsafe, raises: [].} =
        message[0 .. 0],
    )
    defer:
      await stream.close()

    await remote.writeLp(@[byte(1), 2, 3])
    let first = await stream.readLp(1024)
    await remote.writeLp(@[byte(4), 5])
    let second = await stream.readLp(1024)
    check:
      first == @[byte(1)]
      second == @[byte(4), 5]

  asyncTest "a reset reaches the wrapped stream and has a metric label":
    let (local, _) = bridgedConnections(dirA = Direction.In)
    let stream = PrefixedStream.new(local, @[])
    let resetsBefore = prefixedStreamResets()

    await stream.reset()

    check:
      local.closed()
      prefixedStreamResets() == resetsBefore + 1
