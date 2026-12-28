#!/usr/bin/env python3
"""End-to-end iOS Simulator (macOS / Apple Silicon) stress suite for logos-delivery.

Runs on macOS with Xcode + iOS Simulator (e.g. GitHub Actions macos-15):
  - Starts local Core service node (Relay + Filter + Store + Lightpush) on 127.0.0.1:60000
  - Runs tcpdump capturing packets on loopback + external interfaces
  - Installs & launches real UIKit PauseTest.app inside booted iOS Simulator
  - Executes:
      S1a: pause(0) race check + 45s wire-silence pcap + resume Store backfill (discv5=false)
      S1b: pause(0) with discv5=true (preset default) wire-silence pcap audit
      S2:  Real UIApplication didEnterBackground + beginBackgroundTask calling pause(0)
           + immediate kill -STOP upon endBackgroundTask (real iOS suspension timing!)
      S3:  Unpaused SIGSTOP suspension (45s + server disconnect) WITHOUT pause/resume
"""
import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import analyze_pcap

BUNDLE_ID = "org.logosdelivery.pausetest"
TOPIC = "/pauseresume/1/test/proto"
SVC_HTTP = "http://127.0.0.1:18645"
CTL_HOST = "127.0.0.1"
CTL_PORT = 19191


def sh(cmd, check=True, timeout=120):
    res = subprocess.run(cmd, shell=isinstance(cmd, str), check=False,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, timeout=timeout)
    if check and res.returncode != 0:
        raise RuntimeError(f"Command failed ({res.returncode}): {cmd}\n{res.stdout}")
    return res


def http_json(path, data=None, timeout=15):
    url = SVC_HTTP + path
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"} if body else {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def app_cmd(payload, timeout=30):
    with socket.create_connection((CTL_HOST, CTL_PORT), timeout=timeout) as s:
        s.settimeout(timeout)
        s.sendall((json.dumps(payload) + "\n").encode())
        buf = b""
        while not buf.endswith(b"\n"):
            chunk = s.recv(4096)
            if not chunk:
                break
            buf += chunk
    return json.loads(buf.decode().strip())


def read_events(log_path):
    if not os.path.exists(log_path):
        return []
    events = []
    with open(log_path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return events


def extract_received(events):
    out = []
    for ev in events:
        if ev.get("kind") == "event" and ev.get("name") == "onMessageReceived":
            try:
                p = json.loads(ev["payload"])
            except Exception:
                p = {}
            out.append({
                "wall_ms": ev["wall_ms"],
                "boot_ms": ev["boot_ms"],
                "mono_ms": ev["mono_ms"],
                "source": p.get("source"),
                "msgHash": p.get("messageHash"),
            })
    return out


def wait_for(pred, timeout=60, poll=0.5, desc="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = pred()
        if last:
            return last
        time.sleep(poll)
    raise TimeoutError(f"Timed out after {timeout}s waiting for {desc} (last={last})")


def launch_fresh_app(udid, log_path):
    sh(["xcrun", "simctl", "terminate", udid, BUNDLE_ID], check=False)
    if os.path.exists(log_path):
        os.remove(log_path)
    env = os.environ.copy()
    env["SIMCTL_CHILD_LOGOS_IOS_LOG_PATH"] = log_path
    res = subprocess.run(["xcrun", "simctl", "launch", udid, BUNDLE_ID],
                         env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=True)
    # Output format: "org.logosdelivery.pausetest: 12345"
    pid = int(res.stdout.strip().split()[-1])
    wait_for(lambda: _try_ping(), timeout=20, poll=0.3, desc="iOS app control server ready")
    return pid


def _try_ping():
    try:
        return app_cmd({"op": "ping"}, timeout=2)
    except Exception:
        return None


def make_edge_config(svc_info, discv5=False, config_style="nested"):
    addr = f"/ip4/127.0.0.1/tcp/{svc_info['tcpPort']}/p2p/{svc_info['peerId']}"
    if config_style == "nested":
        ov = {
            "cluster-id": 3,
            "num-shards-in-network": 1,
            "entry-node": [addr],
            "storenode": addr,
            "backfill-enabled": True,
            "local-storage-path": ":memory:",
            "log-level": "DEBUG",
        }
        if discv5 is not None:
            ov["discv5-discovery"] = discv5
        return json.dumps({"mode": "Edge", "messagingOverrides": ov})
    cfg = {
        "mode": "Edge",
        "cluster-id": 3,
        "num-shards-in-network": 1,
        "shard": [0],
        "entry-node": [addr],
        "storenode": addr,
        "filternode": addr,
        "lightpushnode": addr,
        "backfill-enabled": True,
        "local-storage-path": ":memory:",
        "log-level": "DEBUG",
    }
    if discv5 is not None:
        cfg["discv5-discovery"] = discv5
    return json.dumps(cfg)


def start_tcpdump(pcap_path, iface):
    return subprocess.Popen(
        ["sudo", "tcpdump", "-U", "-i", iface, "-w", pcap_path,
         "port 60000 or port 60001 or port 53 or port 9000"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )


def stop_tcpdump(proc):
    if proc is None:
        return
    subprocess.run(["sudo", "kill", "-INT", str(proc.pid)], check=False)
    try:
        proc.wait(timeout=5)
    except Exception:
        subprocess.run(["sudo", "kill", "-KILL", str(proc.pid)], check=False)


def analyze_two_pcaps(lo_pcap, ext_pcap, start_ts, end_ts, svc_ports):
    pkts = []
    for p in (lo_pcap, ext_pcap):
        if os.path.exists(p):
            try:
                pkts.extend(analyze_pcap.parse_pcap(p))
            except Exception as e:
                print(f"  [WARN] pcap parse {p}: {e}")
    return analyze_pcap.summarize(pkts, start_ts=start_ts, end_ts=end_ts, service_ports=svc_ports)


def run_s1_pause_resume(udid, svc_info, workdir, lo_pcap, ext_pcap, label="ios_s1", discv5=False, config_style="nested"):
    print(f"\n=== [{label}] iOS Simulator pause(0) race + 45s wire-silence + Store backfill (discv5={discv5}) ===")
    log_path = os.path.join(workdir, f"{label}_events.jsonl")
    pid = launch_fresh_app(udid, log_path)
    assert app_cmd({"op": "create", "arg": make_edge_config(svc_info, discv5=discv5, config_style=config_style)})["ret"] == 0
    assert app_cmd({"op": "start"})["ret"] == 0
    assert app_cmd({"op": "subscribe", "arg": TOPIC})["ret"] == 0
    wait_for(lambda: http_json("/peers")["count"] == 1, timeout=30, desc="service peer == 1")
    time.sleep(3.0)

    pre = http_json("/publish", {"contentTopic": TOPIC, "payload": f"{label}-pre"})
    wait_for(lambda: any(m["msgHash"] == pre["msgHash"] for m in extract_received(read_events(log_path))),
             timeout=20, desc="pre live msg")

    t_pause = time.time()
    p_res = app_cmd({"op": "pause", "ms": 0})
    t_srv_disc = None
    try:
        wait_for(lambda: http_json("/peers")["count"] == 0, timeout=15, desc="peer disconnect")
        t_srv_disc = time.time()
    except TimeoutError:
        print("  [WARN] Service node still sees iOS peer 15s after pause(0)")

    evs = read_events(log_path)
    pause_reply = next((e for e in evs if e["kind"] == "reply" and e["name"] == "pause"), None)
    pause_call = next((e for e in evs if e["kind"] == "call" and e["name"] == "pause"), None)
    left_evs = [e for e in evs if e["kind"] == "event" and e["name"] == "onConnectionChange"
                and ("EventDisconnected" in e.get("payload", "") or "Left" in e.get("payload", ""))
                and pause_call and e["boot_ms"] >= pause_call["boot_ms"]]
    race_ms = (left_evs[0]["boot_ms"] - pause_reply["boot_ms"]) if (left_evs and pause_reply) else None
    print(f"  [RACE CHECK] pause ret={p_res['ret']} delta(Disconnected - onReply) = {race_ms} ms")

    t_q0 = time.time() + 3.0
    time.sleep(3.0)
    g1 = http_json("/publish", {"contentTopic": TOPIC, "payload": f"{label}-gap1"})
    time.sleep(20.0)
    g2 = http_json("/publish", {"contentTopic": TOPIC, "payload": f"{label}-gap2"})
    time.sleep(22.0)
    t_q1 = time.time()

    leaked = [m for m in extract_received(read_events(log_path)) if m["msgHash"] in (g1["msgHash"], g2["msgHash"])]

    t_res = time.time()
    assert app_cmd({"op": "resume"})["ret"] == 0
    rec = wait_for(
        lambda: {m["msgHash"]: m for m in extract_received(read_events(log_path))}
        if {g1["msgHash"], g2["msgHash"]}.issubset({m["msgHash"] for m in extract_received(read_events(log_path))})
        else None,
        timeout=110, poll=1.0, desc="backfill"
    )
    bf_sec = round(time.time() - t_res, 2)
    print(f"  [RESUME OK] Backfill in {bf_sec}s, sources=({rec[g1['msgHash']]['source']}, {rec[g2['msgHash']]['source']})")

    app_cmd({"op": "stop"})
    app_cmd({"op": "destroy"})
    sh(["xcrun", "simctl", "terminate", udid, BUNDLE_ID], check=False)

    pcap_sum = analyze_two_pcaps(lo_pcap, ext_pcap, t_q0, t_q1, (svc_info["tcpPort"], svc_info["quicPort"]))
    print(f"  [PCAP QUIET WINDOW] {json.dumps(pcap_sum['counts'])}")
    return {
        "scenario": label,
        "pid": pid,
        "discv5": discv5,
        "race_left_minus_reply_ms": race_ms,
        "srv_disc_sec": round(t_srv_disc - t_pause, 3) if t_srv_disc else None,
        "leaked_during_pause": len(leaked),
        "backfill_sec": bf_sec,
        "pcap_quiet": pcap_sum,
    }


def run_s2_ios_begin_bg_task_race(udid, svc_info, workdir, config_style="nested"):
    print("\n=== [ios_s2_bg_task_suspend] Real UIApplication didEnterBackground + beginBackgroundTask + immediate SIGSTOP ===")
    log_path = os.path.join(workdir, "ios_s2_events.jsonl")
    pid = launch_fresh_app(udid, log_path)
    app_cmd({"op": "set_auto_bg", "pause": 1, "ms": 0, "resume": 1})
    assert app_cmd({"op": "create", "arg": make_edge_config(svc_info, discv5=False, config_style=config_style)})["ret"] == 0
    assert app_cmd({"op": "start"})["ret"] == 0
    assert app_cmd({"op": "subscribe", "arg": TOPIC})["ret"] == 0
    wait_for(lambda: http_json("/peers")["count"] == 1, timeout=30, desc="peer == 1")
    time.sleep(3.0)

    # Background our app for real in iOS Simulator by launching Settings in front!
    sh(["xcrun", "simctl", "launch", udid, "com.apple.Preferences"])
    # Wait for endBackgroundTask_called, then IMMEDIATELY SIGSTOP the app (matching real iPhone suspension!)
    end_ev = wait_for(
        lambda: next((e for e in read_events(log_path) if e["name"] == "endBackgroundTask_called"), None),
        timeout=15, poll=0.02, desc="endBackgroundTask_called"
    )
    os.kill(pid, signal.SIGSTOP)
    time.sleep(0.5)
    peers_right_after_stop = http_json("/peers")["count"]
    print(f"  [REAL iOS RACE PROOF] Immediately after endBackgroundTask + SIGSTOP, service peers = {peers_right_after_stop} "
          f"({'BUG: socket STILL OPEN because pause(0) returned before disconnecting!' if peers_right_after_stop > 0 else 'CLEAN: disconnected before endBackgroundTask'})")

    g1 = http_json("/publish", {"contentTopic": TOPIC, "payload": "ios-s2-gap1"})
    time.sleep(10.0)
    os.kill(pid, signal.SIGCONT)
    sh(["xcrun", "simctl", "launch", udid, BUNDLE_ID])

    rec = wait_for(
        lambda: {m["msgHash"]: m for m in extract_received(read_events(log_path))}
        if g1["msgHash"] in {m["msgHash"] for m in extract_received(read_events(log_path))}
        else None,
        timeout=110, poll=1.0, desc="s2 backfill"
    )
    print(f"  [OK] S2 gap delivered: source={rec[g1['msgHash']]['source']}")
    sh(["xcrun", "simctl", "terminate", udid, BUNDLE_ID], check=False)
    return {
        "scenario": "ios_s2_bg_task_suspend",
        "peers_still_open_when_endBackgroundTask_fired": peers_right_after_stop,
        "gap1_source": rec[g1["msgHash"]]["source"],
    }


def run_s3_unpaused_sigstop(udid, svc_info, workdir, config_style="nested"):
    print("\n=== [ios_s3_unpaused_sigstop] 45s SIGSTOP freeze + server drop WITHOUT pause/resume ===")
    log_path = os.path.join(workdir, "ios_s3_events.jsonl")
    pid = launch_fresh_app(udid, log_path)
    assert app_cmd({"op": "create", "arg": make_edge_config(svc_info, discv5=False, config_style=config_style)})["ret"] == 0
    assert app_cmd({"op": "start"})["ret"] == 0
    assert app_cmd({"op": "subscribe", "arg": TOPIC})["ret"] == 0
    wait_for(lambda: http_json("/peers")["count"] == 1, timeout=30, desc="peer == 1")
    time.sleep(3.0)

    os.kill(pid, signal.SIGSTOP)
    time.sleep(2.0)
    g1 = http_json("/publish", {"contentTopic": TOPIC, "payload": "ios-s3-gap1"})
    time.sleep(20.0)
    http_json("/disconnect_all", {})
    g2 = http_json("/publish", {"contentTopic": TOPIC, "payload": "ios-s3-gap2"})
    time.sleep(23.0)

    t_wake = time.time()
    os.kill(pid, signal.SIGCONT)
    recovered = False
    rec_sec = None
    sources = {}
    try:
        hm = wait_for(
            lambda: {m["msgHash"]: m for m in extract_received(read_events(log_path))}
            if {g1["msgHash"], g2["msgHash"]}.issubset({m["msgHash"] for m in extract_received(read_events(log_path))})
            else None,
            timeout=120, poll=1.0, desc="unpaused iOS recovery"
        )
        recovered = True
        rec_sec = round(time.time() - t_wake, 2)
        sources = {k: hm[k]["source"] for k in (g1["msgHash"], g2["msgHash"])}
        print(f"  [OK] Unpaused iOS auto-recovered in {rec_sec}s! sources={sources}")
    except TimeoutError as e:
        print(f"  [FAIL] Unpaused iOS auto-recovery failed: {e}")

    sh(["xcrun", "simctl", "terminate", udid, BUNDLE_ID], check=False)
    return {
        "scenario": "ios_s3_unpaused_sigstop",
        "auto_recovered_without_resume": recovered,
        "auto_recovery_sec": rec_sec,
        "sources": sources,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--udid", required=True)
    ap.add_argument("--app", required=True)
    ap.add_argument("--service-bin", required=True)
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--config-style", choices=["nested", "flat"], default="nested")
    args = ap.parse_args()

    os.makedirs(args.workdir, exist_ok=True)
    lo_pcap = os.path.join(args.workdir, "ios_lo0.pcap")
    ext_pcap = os.path.join(args.workdir, "ios_en0.pcap")

    svc_log = open(os.path.join(args.workdir, "service_node.log"), "w")
    svc_proc = subprocess.Popen([args.service_bin, "60000", "60001", "18645", "3"],
                                stdout=svc_log, stderr=subprocess.STDOUT)
    td_lo = start_tcpdump(lo_pcap, "lo0")
    td_ext = start_tcpdump(ext_pcap, "en0")
    try:
        svc_info = wait_for(lambda: _try_svc(), timeout=30, poll=0.5, desc="service node")
        print(f"Service node ready: {svc_info}")
        sh(["xcrun", "simctl", "install", args.udid, args.app])

        results = [
            run_s1_pause_resume(args.udid, svc_info, args.workdir, lo_pcap, ext_pcap,
                                "ios_s1a_no_discv5", discv5=False, config_style=args.config_style),
            run_s1_pause_resume(args.udid, svc_info, args.workdir, lo_pcap, ext_pcap,
                                "ios_s1b_default_discv5", discv5=None, config_style=args.config_style),
            run_s2_ios_begin_bg_task_race(args.udid, svc_info, args.workdir, config_style=args.config_style),
            run_s3_unpaused_sigstop(args.udid, svc_info, args.workdir, config_style=args.config_style),
        ]
        report = os.path.join(args.workdir, "ios_report.json")
        with open(report, "w") as f:
            json.dump(results, f, indent=2)
        print(f"\n=== FINAL iOS REPORT written to {report} ===")
        print(json.dumps(results, indent=2))
    finally:
        stop_tcpdump(td_lo)
        stop_tcpdump(td_ext)
        try:
            http_json("/quit", {})
        except Exception:
            pass
        svc_proc.terminate()
        svc_proc.wait(timeout=5)
        svc_log.close()


def _try_svc():
    try:
        return http_json("/info", timeout=2)
    except Exception:
        return None


if __name__ == "__main__":
    main()
