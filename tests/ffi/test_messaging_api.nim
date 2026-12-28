{.used.}

import std/[json, strutils]
import chronos, results, stew/byteutils, testutils/unittests
import brokers/broker_context
import
  logos_delivery,
  logos_delivery/waku/[waku_core, waku_node, waku_archive/driver, api/publish],
  logos_delivery/waku/common/base64,
  library/json_event,
  library/utils,
  library/logos_delivery_api/messaging_api,
  ./ffi_nimmain_stub,
  ../testlib/[wakucore, wakunode, wakunodeconf],
  ../waku_archive/archive_utils

suite "FFI messaging events anonymized JSON":
  test "message_sent and message_propagated flatten anonymized into JSON":
    const hash = "0x" & repeat('a', 64)

    for anonymized in [false, true]:
      let sent = parseJson(
        $newJsonEvent(
          "message_sent", MessageSentEvent(messageHash: hash, anonymized: anonymized)
        )
      )
      check:
        sent["eventType"].getStr() == "message_sent"
        sent["messageHash"].getStr() == hash
        sent["anonymized"].getBool() == anonymized

      let propagated = parseJson(
        $newJsonEvent(
          "message_propagated",
          MessagePropagatedEvent(messageHash: hash, anonymized: anonymized),
        )
      )
      check:
        propagated["eventType"].getStr() == "message_propagated"
        propagated["messageHash"].getStr() == hash
        propagated["anonymized"].getBool() == anonymized

suite "FFI messaging API logosdelivery_max_payload_size":
  const Topic = "/test/1/ffi-max-payload/proto"

  proc newFfiDelivery(level: AnonymityLevel): Future[LogosDelivery] {.async.} =
    var conf = defaultTestNodeConf()
    conf.kernel.quicSupport = false
    conf.anonymityLevel = Opt.some(level)
    conf.kernel.mix = Opt.some(level != AnonymityLevel.None)
    var delivery: LogosDelivery
    lockNewGlobalBrokerContext:
      delivery = (await LogosDelivery.new(conf)).expect("LogosDelivery.new")
    return delivery

  asyncTest "returns decimal limits before start and rejects invalid inputs":
    let noneDelivery = await newFfiDelivery(AnonymityLevel.None)
    let prefDelivery = await newFfiDelivery(AnonymityLevel.Preferred)
    let reqDelivery = await newFfiDelivery(AnonymityLevel.Required)

    let noneRes = await noneDelivery.logosdelivery_max_payload_size(Topic)
    let prefRes = await prefDelivery.logosdelivery_max_payload_size(Topic)
    let reqRes = await reqDelivery.logosdelivery_max_payload_size(Topic)
    check:
      noneRes.isOk()
      prefRes.isOk()
      reqRes.isOk()
      noneRes.value == prefRes.value
      noneRes.value ==
        $noneDelivery.messagingClient.maxPayloadSize(ContentTopic(Topic)).expect("None")
      reqRes.value ==
        $reqDelivery.messagingClient.maxPayloadSize(ContentTopic(Topic)).expect(
          "Required"
        )
      parseInt(noneRes.value) > parseInt(reqRes.value)

    for (badTopicStr, wantSubstr) in [
      ("", "MissingRequiredField: content_topic"),
      ("not-a-topic", "shard"),
      ("/app/1/\xFF/proto", "DecodeFailure: content_topic is not valid UTF-8"),
    ]:
      let badTopicErr =
        (await noneDelivery.logosdelivery_max_payload_size(badTopicStr)).errorOr("")
      check:
        badTopicErr.startsWith("MaxPayloadSize failed: ")
        wantSubstr in badTopicErr

    var noneStarted, reqStarted = false
    defer:
      if noneStarted:
        let stopRes = await noneDelivery.stop()
        check stopRes.isOk()
      if reqStarted:
        let stopRes = await reqDelivery.stop()
        check stopRes.isOk()
    (await noneDelivery.start()).expect("start none")
    noneStarted = true
    (await reqDelivery.start()).expect("start req")
    reqStarted = true
    let runningNone = await noneDelivery.logosdelivery_max_payload_size(Topic)
    let runningReq = await reqDelivery.logosdelivery_max_payload_size(Topic)
    (await noneDelivery.stop()).expect("stop none")
    noneStarted = false
    (await reqDelivery.stop()).expect("stop req")
    reqStarted = false
    let stoppedNone = await noneDelivery.logosdelivery_max_payload_size(Topic)
    let stoppedReq = await reqDelivery.logosdelivery_max_payload_size(Topic)
    check:
      runningNone == noneRes
      runningReq == reqRes
      stoppedNone == noneRes
      stoppedReq == reqRes

  asyncTest "refuses a kernel-only node":
    var kernelOnly: LogosDelivery
    lockNewGlobalBrokerContext:
      kernelOnly = (
        await LogosDelivery.new(
          LogosDeliveryConf.init(defaultTestWakuNodeConf()).expect("kernel conf")
        )
      ).expect("LogosDelivery.new")

    let kernelOnlyErr =
      (await kernelOnly.logosdelivery_max_payload_size(Topic)).errorOr("")
    check:
      "MaxPayloadSize failed: " in kernelOnlyErr
      "kernel-only" in kernelOnlyErr

suite "FFI messaging API logosdelivery_query_history":
  const
    HistoryTopic = "/test/1/ffi-history/proto"
    BaseTime = Timestamp(1_700_000_000_000_000_000'i64)
    OneHour = chronos.hours(1).nanos

  test "getProtoInt64 treats null as none and rejects non decimal values":
    let node = parseJson(
      """{"a": 42, "b": "99", "neg": -1, "minStr": "-9223372036854775808", "maxStr": "9223372036854775807", "c": null, "d": true, "e": 1.5, "f": "1_000", "g": "+42", "over": "9223372036854775808", "ws": " 42", "empty": "", "dash": "-"}"""
    )
    check:
      node.getProtoInt64("a").valueOr(Opt.none(int64)) == Opt.some(42'i64)
      node.getProtoInt64("b").valueOr(Opt.none(int64)) == Opt.some(99'i64)
      node.getProtoInt64("neg").valueOr(Opt.none(int64)) == Opt.some(-1'i64)
      node.getProtoInt64("minStr").valueOr(Opt.none(int64)) == Opt.some(int64.low)
      node.getProtoInt64("maxStr").valueOr(Opt.none(int64)) == Opt.some(int64.high)
      node.getProtoInt64("c").isOk()
      node.getProtoInt64("c").valueOr(Opt.some(-1'i64)).isNone()
      node.getProtoInt64("missing").isOk()
      node.getProtoInt64("missing").valueOr(Opt.some(-1'i64)).isNone()
      node.getProtoInt64("d").isErr()
      node.getProtoInt64("e").isErr()
      node.getProtoInt64("f").isErr()
      node.getProtoInt64("g").isErr()
      node.getProtoInt64("over").isErr()
      node.getProtoInt64("ws").isErr()
      node.getProtoInt64("empty").isErr()
      node.getProtoInt64("dash").isErr()

  asyncTest "fetches history pages over FFI and validates JSON input":
    var storeNode: WakuNode
    var driver: ArchiveDriver
    lockNewGlobalBrokerContext:
      storeNode = newTestWakuNode(generateSecp256k1Key(), quicEnabled = false)
      driver = newSqliteArchiveDriver()
      storeNode.mountArchive(driver).expect("mountArchive")
      storeNode.mountMetadata(TestClusterId, @[0'u16]).expect("mountMetadata")
      await storeNode.mountStore()
      await storeNode.start()

    var delivery: LogosDelivery
    defer:
      if not delivery.isNil():
        let closeDelivery = await delivery.close()
        check closeDelivery.isOk()
      await storeNode.stop()
      let closeDriver = await driver.close()
      check closeDriver.isOk()

    let storePeer = storeNode.peerInfo.toRemotePeerInfo()
    var conf = defaultTestNodeConf()
    conf.kernel.quicSupport = false
    conf.kernel.storenode = $storePeer.addrs[0] & "/p2p/" & $storePeer.peerId

    lockNewGlobalBrokerContext:
      delivery = (await LogosDelivery.new(conf)).expect("LogosDelivery.new")

    let pubsubTopic = delivery.waku
      .resolvePubsubTopic(ContentTopic(HistoryTopic))
      .expect("resolve shard")
    let msg1 = fakeWakuMessage(
      payload = "alpha".toBytes(), contentTopic = HistoryTopic, ts = BaseTime + 1_000
    )
    let msg2 = fakeWakuMessage(
      payload = "beta".toBytes(), contentTopic = HistoryTopic, ts = BaseTime + 2_000
    )
    let h1 = computeMessageHash(pubsubTopic, msg1)
    let h2 = computeMessageHash(pubsubTopic, msg2)
    let put1 = (await driver.put(h1, pubsubTopic, msg1)).expect("put msg1")
    let put2 = (await driver.put(h2, pubsubTopic, msg2)).expect("put msg2")
    require:
      put1
      put2

    let req1 = $(
      %*{
        "contentTopic": HistoryTopic,
        "startTime": $BaseTime,
        "endTime": BaseTime + OneHour,
        "cursor": newJNull(),
        "pageSize": 1,
      }
    )
    let stoppedErr = (await delivery.logosdelivery_query_history(req1)).errorOr("")
    check "node is not started" in stoppedErr

    (await delivery.start()).expect("start delivery")

    let page1Str =
      (await delivery.logosdelivery_query_history(req1)).expect("ffi page 1")
    let page1 = parseJson(page1Str)
    require page1["messages"].len == 1
    check:
      page1["messages"][0]["messageHash"].getStr() == h1.to0xHex()
      page1["messages"][0]["message"]["contentTopic"].getStr() == HistoryTopic
      base64
        .decode(Base64String(page1["messages"][0]["message"]["payload"].getStr()))
        .valueOr(@[]) == "alpha".toBytes()
      page1{"cursor"}.getStr() == h1.to0xHex()

    let req2 = $(
      %*{
        "contentTopic": HistoryTopic,
        "startTime": BaseTime,
        "endTime": BaseTime + OneHour,
        "cursor": h1.to0xHex(),
        "pageSize": 10,
      }
    )
    let page2Str =
      (await delivery.logosdelivery_query_history(req2)).expect("ffi page 2")
    let page2 = parseJson(page2Str)
    require page2["messages"].len == 1
    check:
      page2["messages"][0]["messageHash"].getStr() == h2.to0xHex()
      not page2.hasKey("cursor")

    for (badJson, wantSubstr) in [
      ("not-json", "failed to parse"),
      ("[]", "must be an object"),
      ("""{"startTime": 1, "endTime": 2}""", "contentTopic"),
      ("""{"contentTopic": "/a/1/b/c", "startTime": null, "endTime": 2}""", "startTime"),
      (
        """{"contentTopic": "/a/1/b/c", "startTime": 1, "endTime": 2, "cursor": "0x1234"}""",
        "invalid cursor hash",
      ),
      (
        """{"contentTopic": "/a/1/b/c", "startTime": 1, "endTime": 2, "cursor": "0x0000000000000000000000000000000000000000000000000000000000000000"}""",
        "cursor must not be empty",
      ),
      (
        """{"contentTopic": "/a/1/b/c", "startTime": 1, "endTime": 2, "pageSize": 0}""",
        "pageSize",
      ),
    ]:
      let badErr = (await delivery.logosdelivery_query_history(badJson)).errorOr("")
      check:
        badErr.startsWith("QueryHistory failed: ")
        wantSubstr in badErr

  asyncTest "refuses a kernel-only node":
    var kernelOnly: LogosDelivery
    lockNewGlobalBrokerContext:
      kernelOnly = (
        await LogosDelivery.new(
          LogosDeliveryConf.init(defaultTestWakuNodeConf()).expect("kernel conf")
        )
      ).expect("LogosDelivery.new")
    defer:
      let closeRes = await kernelOnly.close()
      check closeRes.isOk()

    let kernelOnlyErr = (
      await kernelOnly.logosdelivery_query_history(
        """{"contentTopic": "/a/1/b/c", "startTime": 1, "endTime": 2}"""
      )
    ).errorOr("")
    check:
      "QueryHistory failed: " in kernelOnlyErr
      "kernel-only" in kernelOnlyErr
