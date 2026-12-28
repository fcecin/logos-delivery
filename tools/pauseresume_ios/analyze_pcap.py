#!/usr/bin/env python3
"""Zero-dependency PCAP analyzer for Android emulator and iOS simulator tests.

Reads a standard libpcap (or pcapng-converted) capture and summarizes packets
within optional [start_wall_s, end_wall_s] windows, classifying traffic to:
  - service_node (given port, TCP vs UDP/QUIC)
  - dns_probe (port 53, highlighting 1.1.1.1 / 1.0.0.1 OnlineMonitor traffic)
  - discv5_or_udp (other UDP, e.g. port 9000 discv5)
  - other_tcp / other
"""
import json
import socket
import struct
import sys


def parse_pcap(path):
    with open(path, "rb") as f:
        ghdr = f.read(24)
        if len(ghdr) < 24:
            return []
        magic = ghdr[:4]
        if magic == b"\xd4\xc3\xb2\xa1":
            endian = "<"
            nano = False
        elif magic == b"\xa1\xb2\xc3\xd4":
            endian = ">"
            nano = False
        elif magic == b"\x4d\x3c\xb2\xa1":
            endian = "<"
            nano = True
        elif magic == b"\xa1\xb2\x3c\x4d":
            endian = ">"
            nano = True
        else:
            raise ValueError(f"Unsupported pcap magic: {magic!r}")

        _, _, _, _, _, _, linktype = struct.unpack(endian + "IHHiIII", ghdr)
        packets = []
        while True:
            phdr = f.read(16)
            if len(phdr) < 16:
                break
            ts_sec, ts_sub, incl_len, orig_len = struct.unpack(endian + "IIII", phdr)
            data = f.read(incl_len)
            if len(data) < incl_len:
                break
            ts = ts_sec + (ts_sub / 1e9 if nano else ts_sub / 1e6)
            pkt = decode_packet(linktype, data)
            if pkt is not None:
                pkt["ts"] = ts
                pkt["len"] = orig_len
                packets.append(pkt)
        return packets


def decode_packet(linktype, data):
    # DLT_EN10MB = 1 (Ethernet), DLT_NULL = 0 (BSD loopback), DLT_LINUX_SLL = 113,
    # DLT_LINUX_SLL2 = 276, DLT_RAW = 101, DLT_PKTAP = 149 (macOS tcpdump -i any)
    ip_off = None
    ethertype = None
    if linktype == 1:  # Ethernet
        if len(data) < 14:
            return None
        ethertype = struct.unpack("!H", data[12:14])[0]
        ip_off = 14
        if ethertype == 0x8100 and len(data) >= 18:
            ethertype = struct.unpack("!H", data[16:18])[0]
            ip_off = 18
    elif linktype == 0:  # BSD Loopback
        if len(data) < 4:
            return None
        fam = struct.unpack("<I", data[:4])[0]
        ethertype = 0x0800 if fam == 2 else (0x86DD if fam in (24, 28, 30) else 0)
        ip_off = 4
    elif linktype == 113:  # Linux SLL
        if len(data) < 16:
            return None
        ethertype = struct.unpack("!H", data[14:16])[0]
        ip_off = 16
    elif linktype == 276:  # Linux SLL2
        if len(data) < 20:
            return None
        ethertype = struct.unpack("!H", data[0:2])[0]
        ip_off = 20
    elif linktype == 101:  # Raw IP
        if len(data) < 1:
            return None
        ver = data[0] >> 4
        ethertype = 0x0800 if ver == 4 else (0x86DD if ver == 6 else 0)
        ip_off = 0
    else:
        return None

    if ethertype == 0x0800:  # IPv4
        if len(data) < ip_off + 20:
            return None
        ihl = (data[ip_off] & 0x0F) * 4
        proto = data[ip_off + 9]
        src = socket.inet_ntop(socket.AF_INET, data[ip_off + 12 : ip_off + 16])
        dst = socket.inet_ntop(socket.AF_INET, data[ip_off + 16 : ip_off + 20])
        l4_off = ip_off + ihl
    elif ethertype == 0x86DD:  # IPv6
        if len(data) < ip_off + 40:
            return None
        proto = data[ip_off + 6]
        src = socket.inet_ntop(socket.AF_INET6, data[ip_off + 8 : ip_off + 24])
        dst = socket.inet_ntop(socket.AF_INET6, data[ip_off + 24 : ip_off + 40])
        l4_off = ip_off + 40
    else:
        return None

    if proto == 6 and len(data) >= l4_off + 14:  # TCP
        sport, dport = struct.unpack("!HH", data[l4_off : l4_off + 4])
        flags = data[l4_off + 13]
        return {"proto": "tcp", "src": src, "dst": dst, "sport": sport, "dport": dport, "tcp_flags": flags}
    if proto == 17 and len(data) >= l4_off + 8:  # UDP
        sport, dport = struct.unpack("!HH", data[l4_off : l4_off + 4])
        dns_q = ""
        if dport == 53 or sport == 53:
            dns_q = extract_dns_qname(data[l4_off + 8 :])
        return {"proto": "udp", "src": src, "dst": dst, "sport": sport, "dport": dport, "dns_qname": dns_q}
    return {"proto": f"ip_{proto}", "src": src, "dst": dst, "sport": 0, "dport": 0}


def extract_dns_qname(payload):
    if len(payload) < 13:
        return ""
    idx = 12
    labels = []
    while idx < len(payload):
        ln = payload[idx]
        if ln == 0:
            break
        if ln & 0xC0:
            break
        idx += 1
        if idx + ln > len(payload):
            break
        try:
            labels.append(payload[idx : idx + ln].decode("ascii", "replace"))
        except Exception:
            break
        idx += ln
    return ".".join(labels)


def summarize(packets, start_ts=None, end_ts=None, service_ports=(60000, 60001)):
    counts = {
        "total": 0,
        "service_tcp": 0,
        "service_udp": 0,
        "dns_one_one_one_one": 0,
        "dns_other": 0,
        "udp_other": 0,
        "tcp_other": 0,
    }
    dns_targets = {}
    udp_endpoints = {}
    service_endpoints = {}

    for p in packets:
        if start_ts is not None and p["ts"] < start_ts:
            continue
        if end_ts is not None and p["ts"] > end_ts:
            continue
        counts["total"] += 1
        sp, dp = p["sport"], p["dport"]
        if p["proto"] == "udp" and (sp == 53 or dp == 53):
            q = p.get("dns_qname", "")
            dst_key = f"{p['dst']}:{dp}({q})" if dp == 53 else f"reply:{p['src']}:{sp}({q})"
            dns_targets[dst_key] = dns_targets.get(dst_key, 0) + 1
            if "one.one.one.one" in q or p["dst"] in ("1.1.1.1", "1.0.0.1") or p["src"] in ("1.1.1.1", "1.0.0.1"):
                counts["dns_one_one_one_one"] += 1
            else:
                counts["dns_other"] += 1
        elif sp in service_ports or dp in service_ports:
            k = f"{p['proto']}:{p['src']}:{sp}->{p['dst']}:{dp}"
            service_endpoints[k] = service_endpoints.get(k, 0) + 1
            if p["proto"] == "tcp":
                counts["service_tcp"] += 1
            else:
                counts["service_udp"] += 1
        elif p["proto"] == "udp":
            counts["udp_other"] += 1
            k = f"{p['src']}:{sp}->{p['dst']}:{dp}"
            udp_endpoints[k] = udp_endpoints.get(k, 0) + 1
        elif p["proto"] == "tcp":
            counts["tcp_other"] += 1

    return {
        "counts": counts,
        "dns_targets": dict(sorted(dns_targets.items(), key=lambda kv: -kv[1])[:20]),
        "service_endpoints": dict(sorted(service_endpoints.items(), key=lambda kv: -kv[1])[:20]),
        "udp_other_top": dict(sorted(udp_endpoints.items(), key=lambda kv: -kv[1])[:20]),
    }


def main():
    if len(sys.argv) < 2:
        print("usage: analyze_pcap.py <pcap> [start_ts] [end_ts] [service_ports_csv]", file=sys.stderr)
        sys.exit(2)
    pcap_path = sys.argv[1]
    start_ts = float(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2] != "-" else None
    end_ts = float(sys.argv[3]) if len(sys.argv) > 3 and sys.argv[3] != "-" else None
    ports = tuple(int(x) for x in sys.argv[4].split(",")) if len(sys.argv) > 4 else (60000, 60001)
    pkts = parse_pcap(pcap_path)
    out = summarize(pkts, start_ts=start_ts, end_ts=end_ts, service_ports=ports)
    out["pcap_total_packets"] = len(pkts)
    if pkts:
        out["pcap_first_ts"] = pkts[0]["ts"]
        out["pcap_last_ts"] = pkts[-1]["ts"]
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
