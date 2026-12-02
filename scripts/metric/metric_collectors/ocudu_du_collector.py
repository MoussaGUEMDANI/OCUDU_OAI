#!/usr/bin/env python3
"""
OCUDU O-DU (disaggregated) - metric collector (Server 3).
Records RAN metrics, CPU usage, and fronthaul rate every 1 s.
"""

import socket
import json
import os
import subprocess
import time
import psutil
import re
import sys
import threading
import signal
from typing import Dict, List, Tuple, Optional, Any

_DIR_ALIASES = {"DL": "DL", "UL": "UL", "BASELINE": "BASELINE", "BASE": "BASELINE", "IDLE": "BASELINE"}

def direction_from_argv(default: str = "DL") -> str:
    args = sys.argv[1:]
    d = default
    for i, a in enumerate(args):
        low = a.lower()
        if low in ("--ul", "--dl", "--baseline", "--idle"):
            d = low[2:]
        elif low.startswith("--dir="):
            d = a.split("=", 1)[1]
        elif low == "--dir" and i + 1 < len(args):
            d = args[i + 1]
    out = _DIR_ALIASES.get(d.strip().upper())
    if out is None:
        raise SystemExit(f"[ERROR] --dir must be DL, UL or BASELINE, got {d!r}")
    return out

def strip_direction_args(args):
    out, skip = [], False
    for a in args:
        if skip:
            skip = False
            continue
        low = a.lower()
        if low == "--dir":
            skip = True
            continue
        if low in ("--ul", "--dl", "--baseline", "--idle") or low.startswith("--dir="):
            continue
        out.append(a)
    return out

MODE = direction_from_argv("DL")

CASES = {
    "DL": {
        "local_directory": "./results/1_DL/3_ocuduRAN/2_dissagg/1_RAN/",
        "base_filename": "ocuduRAN_DL_Disaggregated_du_metrics_collect_udp_s24_",
    },
    "UL": {
        "local_directory": "./results/2_UL/3_OCUDU/2_dissagg/1_RAN/",
        "base_filename": "ocuduRAN_UL_Disaggregated_du_metrics_collect_udp_s24_",
    },
    "BASELINE": {
        "local_directory": "./results/3_BASELINE/3_OCUDU/2_dissagg/1_RAN/",
        "base_filename": "ocuduRAN_BASELINE_Disaggregated_du_metrics_collect_udp_s24_",
    },
}

if MODE not in CASES:
    raise ValueError(f"Invalid MODE='{MODE}'. Valid modes: {list(CASES.keys())}")

local_directory = CASES[MODE]["local_directory"]
base_filename = CASES[MODE]["base_filename"]

UDP_IP = "127.0.0.1"
UDP_PORT = 55555

extension = ".json"

FH_INTERFACE = "enp193s0f1np1"
FH_VF_INDEX = 0
RUN_DURATION = 72

SHOW_DASHBOARD = True
SHOW_BARS = True
BAR_WIDTH = 28
PEAK_DECAY = 0.985
HIDE_CURSOR = True

MATCH_CMDLINE_REGEX = re.compile(r"^\S*/(odu|du|srsdu|ocudu_du|ocudu-du)(\s|$)")
MATCH_COMM_WHITELIST = {"odu", "srsdu", "ocudu_du", "ocudu-du"}

CPU_COUNT = psutil.cpu_count(logical=True) or 1

_prev_energy_joules: Optional[float] = None
_prev_energy_time: Optional[float] = None

_prev_proc_io: Dict[int, Dict[str, float]] = {}
_cpu_primed_pids: set[int] = set()
_proc_cache: Dict[int, psutil.Process] = {}

_prev_sys_disk: Optional[Dict[str, float]] = None
_prev_sys_disk_t: Optional[float] = None

_peaks: Dict[str, float] = {
    "fh_rx": 1.0, "fh_tx": 1.0, "fh_if_rx": 1.0, "fh_if_tx": 1.0,
    "cpu_sum": 1.0, "cpu_norm": 1.0, "mem_pct": 1.0,
    "gnb_r_mbs": 1.0, "gnb_w_mbs": 1.0, "sys_r_mbs": 1.0, "sys_w_mbs": 1.0,
    "power_w": 1.0,
    "ue_entries": 1.0,
}

terminate = False
interrupted = False

def ansi_hide_cursor() -> None:
    sys.stdout.write("\033[?25l")
    sys.stdout.flush()

def ansi_show_cursor() -> None:
    sys.stdout.write("\033[?25h")
    sys.stdout.flush()

def ansi_home_clear_to_end() -> None:
    sys.stdout.write("\033[H\033[J")

def _update_peak(key: str, value: float) -> float:
    v = float(value)
    _peaks[key] = max(_peaks.get(key, 1.0) * PEAK_DECAY, v, 1.0)
    return _peaks[key]

def _bar(value: float, peak: float, width: int = BAR_WIDTH, solid: str = "█", empty: str = "-") -> str:
    peak = max(float(peak), 1e-9)
    ratio = max(0.0, min(1.0, float(value) / peak))
    filled = int(round(ratio * width))
    return solid * filled + empty * (width - filled)

def _maybe_bar(val: float, peak: float) -> str:
    if not SHOW_BARS:
        return ""
    return f"[{_bar(val, peak)}]"

def _fmt_bytes(n: float) -> str:
    try:
        n = float(n)
    except Exception:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    v = n
    i = 0
    while v >= 1024.0 and i < len(units) - 1:
        v /= 1024.0
        i += 1
    if i == 0:
        return f"{int(v)} {units[i]}"
    return f"{v:.2f} {units[i]}"

def _fmt_mbps(mbps: float) -> str:
    try:
        mbps = float(mbps)
    except Exception:
        mbps = 0.0
    return f"{mbps:7.1f} Mbps"

def get_next_filename() -> str:
    os.makedirs(local_directory, exist_ok=True)
    existing = [f for f in os.listdir(local_directory) if f.startswith(base_filename) and f.endswith(extension)]
    indices: List[int] = []
    for f in existing:
        suffix = f[len(base_filename):-len(extension)]
        if suffix.isdigit():
            indices.append(int(suffix))
    next_index = (max(indices) if indices else 0) + 1
    return os.path.join(local_directory, f"{base_filename}{next_index}{extension}")

def fix_json_file(path: str) -> Optional[str]:
    if not os.path.exists(path):
        return None

    backup = path + ".bak"
    os.rename(path, backup)

    entries: List[dict] = []
    buffer = ""

    with open(backup, "r") as f:
        for line in f:
            buffer += line.strip()
            if buffer.count("{") == buffer.count("}"):
                try:
                    obj = json.loads(buffer)
                    if isinstance(obj, dict):
                        entries.append(obj)
                except json.JSONDecodeError:
                    pass
                buffer = ""

    if not entries:
        try:
            os.remove(backup)
        except Exception:
            pass
        return None

    fixed_path = path
    with open(fixed_path, "w") as f:
        json.dump(entries, f, indent=4)

    try:
        os.remove(backup)
    except Exception:
        pass

    print(f"[INFO] Fixed JSON array → {fixed_path}")
    return fixed_path

def cleanup_partial_files(path: Optional[str]) -> None:
    if not path:
        return
    for candidate in (path, path + ".bak"):
        try:
            if os.path.exists(candidate):
                os.remove(candidate)
                print(f"[INFO] Removed partial file: {candidate}")
        except Exception as e:
            print(f"[WARN] Could not remove partial file {candidate}: {e}")

_RAPL_BASE = "/sys/class/powercap"
_rapl_prev: Dict[str, int] = {}
_rapl_total_j = 0.0

def _rapl_zones() -> List[Tuple[str, int]]:
    zones: List[Tuple[str, int]] = []
    try:
        for name in sorted(os.listdir(_RAPL_BASE)):
            if not re.fullmatch(r"intel-rapl:\d+", name):
                continue
            zdir = os.path.join(_RAPL_BASE, name)
            if not os.path.exists(os.path.join(zdir, "energy_uj")):
                continue
            try:
                with open(os.path.join(zdir, "max_energy_range_uj")) as f:
                    rng = int(f.read().strip())
            except Exception:
                rng = 0
            zones.append((zdir, rng))
    except Exception:
        pass
    return zones

_RAPL_ZONES = _rapl_zones()

def get_energy_usage_joules() -> float:
    global _rapl_total_j
    for zdir, rng in _RAPL_ZONES:
        try:
            with open(os.path.join(zdir, "energy_uj")) as f:
                cur = int(f.read().strip())
        except Exception:
            continue
        prev = _rapl_prev.get(zdir)
        _rapl_prev[zdir] = cur
        if prev is None:
            continue
        delta = cur - prev
        if delta < 0 and rng > 0:
            delta += rng
        if delta >= 0:
            _rapl_total_j += delta / 1_000_000.0
    return _rapl_total_j

def _system_disk_rates() -> Dict[str, float]:
    global _prev_sys_disk, _prev_sys_disk_t

    now = time.time()
    dsk = psutil.disk_io_counters()

    snap = {
        "read_bytes": float(getattr(dsk, "read_bytes", 0.0)),
        "write_bytes": float(getattr(dsk, "write_bytes", 0.0)),
        "read_count": float(getattr(dsk, "read_count", 0.0)),
        "write_count": float(getattr(dsk, "write_count", 0.0)),
    }

    out = {
        "SYS_disk_read_Bps": 0.0,
        "SYS_disk_write_Bps": 0.0,
        "SYS_disk_read_iops": 0.0,
        "SYS_disk_write_iops": 0.0,
    }

    if _prev_sys_disk is not None and _prev_sys_disk_t is not None:
        dt = now - _prev_sys_disk_t
        if dt > 0:
            out["SYS_disk_read_Bps"] = (snap["read_bytes"] - _prev_sys_disk["read_bytes"]) / dt
            out["SYS_disk_write_Bps"] = (snap["write_bytes"] - _prev_sys_disk["write_bytes"]) / dt
            out["SYS_disk_read_iops"] = (snap["read_count"] - _prev_sys_disk["read_count"]) / dt
            out["SYS_disk_write_iops"] = (snap["write_count"] - _prev_sys_disk["write_count"]) / dt

    _prev_sys_disk = snap
    _prev_sys_disk_t = now
    return out

def _ifstat_available() -> bool:
    try:
        subprocess.run(["ifstat", "-h"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        return True
    except FileNotFoundError:
        return False

def _extract_floats(line: str) -> List[float]:
    nums = re.findall(r"[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?", line)
    out: List[float] = []
    for n in nums:
        try:
            out.append(float(n))
        except Exception:
            pass
    return out

class IfstatReader:
    def __init__(self, interface: str) -> None:
        self.interface = interface
        self.latest: Tuple[float, float] = (0.0, 0.0)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._proc: Optional[subprocess.Popen] = None
        self._thr: Optional[threading.Thread] = None

    def start(self) -> None:
        cmd = ["ifstat", "-i", self.interface, "-q", "1"]
        self._proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        self._thr = threading.Thread(target=self._run, daemon=True)
        self._thr.start()

    def stop(self) -> None:
        self._stop.set()
        try:
            if self._proc and self._proc.poll() is None:
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
        except Exception:
            pass

    def get(self) -> Tuple[float, float]:
        with self._lock:
            return self.latest

    def _run(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None
        for line in self._proc.stdout:
            if self._stop.is_set():
                break
            ln = line.strip()
            if not ln or re.search(r"[A-Za-z]", ln):
                continue
            nums = _extract_floats(ln)
            if len(nums) < 2:
                continue
            rx_kBs = float(nums[-2])
            tx_kBs = float(nums[-1])
            with self._lock:
                self.latest = (rx_kBs * 0.008, tx_kBs * 0.008)

def _vf_hw_bytes(iface: str, vf_index: int) -> Optional[Tuple[int, int]]:
    try:
        out = subprocess.run(["ip", "-s", "-j", "link", "show", "dev", iface],
                             capture_output=True, text=True, timeout=2).stdout
        data = json.loads(out)
        for vf in data[0].get("vfinfo_list", []):
            if int(vf.get("vf", -1)) == vf_index and "stats" in vf:
                st = vf["stats"]
                return int(st["rx"]["bytes"]), int(st["tx"]["bytes"])
    except Exception:
        return None
    return None

def _pf_kernel_bytes(iface: str) -> Optional[Tuple[int, int]]:
    c = psutil.net_io_counters(pernic=True).get(iface)
    return (int(c.bytes_recv), int(c.bytes_sent)) if c else None

class WireRate:

    def __init__(self, iface: str, vf_index: int) -> None:
        self.iface = iface
        self.vf_index = vf_index
        self.source = "vf_hw_counters" if _vf_hw_bytes(iface, vf_index) is not None else "pf_kernel_counters"
        self._prev: Optional[Tuple[int, int]] = None
        self._prev_t: Optional[float] = None

    def _read(self) -> Optional[Tuple[int, int]]:
        if self.source == "vf_hw_counters":
            return _vf_hw_bytes(self.iface, self.vf_index)
        return _pf_kernel_bytes(self.iface)

    def sample(self) -> Tuple[float, float]:
        now = time.monotonic()
        cur = self._read()
        if cur is None:
            return 0.0, 0.0
        rx_mbps = tx_mbps = 0.0
        if self._prev is not None and self._prev_t is not None:
            dt = max(now - self._prev_t, 1e-9)
            rx_mbps = max(cur[0] - self._prev[0], 0) * 8.0 / dt / 1e6
            tx_mbps = max(cur[1] - self._prev[1], 0) * 8.0 / dt / 1e6
        self._prev, self._prev_t = cur, now
        return rx_mbps, tx_mbps

def _parse_cpu_list(text: str) -> List[int]:
    cpus: List[int] = []
    for part in (text or "").strip().split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            cpus.extend(range(int(a), int(b) + 1))
        else:
            cpus.append(int(part))
    return cpus

def _read_sys(path: str) -> str:
    try:
        with open(path) as f:
            return f.read().strip()
    except Exception:
        return ""

ISOLATED_CPUS = _parse_cpu_list(_read_sys("/sys/devices/system/cpu/isolated"))
_percpu_primed = False

def _percpu_isolated() -> Dict[str, float]:
    global _percpu_primed
    vals = psutil.cpu_percent(interval=None, percpu=True)
    if not _percpu_primed:
        _percpu_primed = True
        return {str(c): 0.0 for c in ISOLATED_CPUS}
    return {str(c): float(vals[c]) for c in ISOLATED_CPUS if c < len(vals)}

def _gnb_affinity(procs: List[psutil.Process]) -> List[int]:
    cpus: set = set()
    for p in procs:
        try:
            cpus.update(p.cpu_affinity())
        except (psutil.NoSuchProcess, psutil.AccessDenied, AttributeError):
            continue
    return sorted(cpus)

def _cpu_list_str(cpus: List[int]) -> str:
    out, start, prev = [], None, None
    for c in sorted(cpus):
        if start is None:
            start = prev = c
        elif c == prev + 1:
            prev = c
        else:
            out.append(f"{start}-{prev}" if start != prev else f"{start}")
            start = prev = c
    if start is not None:
        out.append(f"{start}-{prev}" if start != prev else f"{start}")
    return ",".join(out)

def host_info(procs: List[psutil.Process]) -> Dict[str, Any]:
    import platform
    model = ""
    for line in _read_sys("/proc/cpuinfo").splitlines():
        if line.startswith("model name"):
            model = line.split(":", 1)[1].strip()
            break
    govs = sorted({_read_sys(f"/sys/devices/system/cpu/cpu{c}/cpufreq/scaling_governor")
                   for c in range(CPU_COUNT)} - {""})
    aff = _gnb_affinity(procs)
    return {
        "cpu_model": model,
        "logical_cpus": psutil.cpu_count(logical=True),
        "physical_cores": psutil.cpu_count(logical=False),
        "smt_active": _read_sys("/sys/devices/system/cpu/smt/active"),
        "isolated_cpus": _read_sys("/sys/devices/system/cpu/isolated"),
        "nohz_full_cpus": _read_sys("/sys/devices/system/cpu/nohz_full"),
        "kernel": platform.release(),
        "kernel_cmdline": _read_sys("/proc/cmdline"),
        "cpu_governors": govs,
        "gnb_pids": [p.pid for p in procs],
        "gnb_affinity": _cpu_list_str(aff),
        "gnb_affinity_count": len(aff),
        "rapl_zones": [os.path.basename(z) for z, _ in _RAPL_ZONES],
        "cpu_measurement": "per-process CPU time from /proc/<pid>/stat (psutil), sampled every 1 s",
        "power_measurement": "RAPL package energy (CPU socket only), wrap-corrected",
    }

def _get_proc(pid: int) -> Optional[psutil.Process]:
    p = _proc_cache.get(pid)
    if p is not None:
        return p
    try:
        p = psutil.Process(pid)
        _proc_cache[pid] = p
        return p
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return None

def _find_target_procs() -> List[psutil.Process]:
    procs: List[psutil.Process] = []
    live_pids = set()

    for info in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            pid = info.info["pid"]
            comm = (info.info.get("name") or "").strip()
            cmd_list = info.info.get("cmdline") or []
            cmd = " ".join(cmd_list).strip()

            if not cmd or cmd.startswith("["):
                if comm in MATCH_COMM_WHITELIST:
                    p = _get_proc(pid)
                    if p:
                        procs.append(p)
                        live_pids.add(pid)
                continue

            if MATCH_CMDLINE_REGEX.search(cmd) or comm in MATCH_COMM_WHITELIST:
                p = _get_proc(pid)
                if p:
                    procs.append(p)
                    live_pids.add(pid)

        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue

    dead = [pid for pid in list(_proc_cache.keys()) if pid not in live_pids]
    for pid in dead:
        _proc_cache.pop(pid, None)

    return procs

def _prime_cpu_percent(p: psutil.Process) -> None:
    if p.pid not in _cpu_primed_pids:
        try:
            p.cpu_percent(interval=None)
            _cpu_primed_pids.add(p.pid)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass

def _proc_io_snapshot(p: psutil.Process) -> Dict[str, int]:
    io = p.io_counters()
    return {
        "read_bytes": int(io.read_bytes),
        "write_bytes": int(io.write_bytes),
        "read_count": int(getattr(io, "read_count", 0)),
        "write_count": int(getattr(io, "write_count", 0)),
    }

def _safe_memory_full_info(p: psutil.Process) -> Dict[str, int]:
    out: Dict[str, int] = {}
    try:
        mi = p.memory_info()
        out["rss_bytes"] = int(mi.rss)
        out["vms_bytes"] = int(mi.vms)
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return out

    try:
        mfi = p.memory_full_info()
        for k in ("uss", "pss", "shared", "swap"):
            if hasattr(mfi, k):
                out[f"{k}_bytes"] = int(getattr(mfi, k))
    except (psutil.NoSuchProcess, psutil.AccessDenied, AttributeError):
        pass

    return out

def get_process_aggregate_metrics() -> Dict[str, Any]:
    global _prev_energy_joules, _prev_energy_time, _prev_proc_io

    now_wall = time.time()

    procs = _find_target_procs()
    for p in procs:
        _prime_cpu_percent(p)

    dt = 0.0
    last_t = _prev_proc_io.get(0, {}).get("t", None)
    if last_t is not None:
        dt = max(0.0, now_wall - float(last_t))
    _prev_proc_io[0] = {"t": now_wall}

    cpu_sum = 0.0
    mem_pct_sum = 0.0

    rss_sum = 0
    uss_sum = 0
    pss_sum = 0

    read_Bps = 0.0
    write_Bps = 0.0
    read_iops = 0.0
    write_iops = 0.0

    for p in procs:
        pid = p.pid
        try:
            cpu_sum += float(p.cpu_percent(interval=None))
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue

        try:
            mem_pct_sum += float(p.memory_percent())
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            pass

        mem = _safe_memory_full_info(p)
        rss_sum += mem.get("rss_bytes", 0)
        uss_sum += mem.get("uss_bytes", 0)
        pss_sum += mem.get("pss_bytes", 0)

        try:
            snap = _proc_io_snapshot(p)
            prev = _prev_proc_io.get(pid)
            if prev is not None and dt > 0:
                read_Bps += (snap["read_bytes"] - float(prev["read_bytes"])) / dt
                write_Bps += (snap["write_bytes"] - float(prev["write_bytes"])) / dt
                read_iops += (snap["read_count"] - float(prev["read_count"])) / dt
                write_iops += (snap["write_count"] - float(prev["write_count"])) / dt
            _prev_proc_io[pid] = snap
        except (psutil.NoSuchProcess, psutil.AccessDenied, AttributeError):
            continue

    cpu_norm_0_100 = cpu_sum / CPU_COUNT
    aff = _gnb_affinity(procs)
    percpu = _percpu_isolated()

    energy_j = get_energy_usage_joules()
    watts = 0.0
    if _prev_energy_joules is not None and _prev_energy_time is not None:
        dj = energy_j - _prev_energy_joules
        dt_energy = now_wall - _prev_energy_time
        if dt_energy > 0:
            watts = dj / dt_energy
    _prev_energy_joules, _prev_energy_time = energy_j, now_wall

    vm = psutil.virtual_memory()
    rates = _system_disk_rates()

    return {
        "GNB_proc_count": int(len(procs)),
        "GNB_cpu_percent_sum": float(cpu_sum),
        "GNB_cores_used": float(cpu_sum / 100.0),
        "GNB_affinity": _cpu_list_str(aff),
        "GNB_affinity_count": int(len(aff)),
        "GNB_cpu_percent_of_affinity": float(cpu_sum / len(aff)) if aff else 0.0,
        "GNB_cpu_percent_of_isolated": float(cpu_sum / len(ISOLATED_CPUS)) if ISOLATED_CPUS else 0.0,
        "GNB_cpu_percent_norm_0_100": float(cpu_norm_0_100),
        "SYS_isolated_cpus": _cpu_list_str(ISOLATED_CPUS),
        "SYS_percpu_isolated": percpu,
        "SYS_isolated_cpu_avg_percent": float(sum(percpu.values()) / len(percpu)) if percpu else 0.0,
        "GNB_mem_percent_sum": float(mem_pct_sum),
        "GNB_rss_bytes": float(rss_sum),
        "GNB_uss_bytes": float(uss_sum),
        "GNB_pss_bytes": float(pss_sum),
        "GNB_io_read_Bps": float(read_Bps),
        "GNB_io_write_Bps": float(write_Bps),
        "GNB_io_read_iops": float(read_iops),
        "GNB_io_write_iops": float(write_iops),
        "SYS_ram_percent": float(vm.percent),
        "SYS_ram_used_bytes": float(vm.used),
        "SYS_ram_available_bytes": float(vm.available),
        "SYS_ram_total_bytes": float(vm.total),
        "SYS_disk_read_Bps": float(rates["SYS_disk_read_Bps"]),
        "SYS_disk_write_Bps": float(rates["SYS_disk_write_Bps"]),
        "SYS_disk_read_iops": float(rates["SYS_disk_read_iops"]),
        "SYS_disk_write_iops": float(rates["SYS_disk_write_iops"]),
        "SYS_energy_joules": float(energy_j),
        "SYS_power_watts": float(watts),
    }

def find_ue_lists_anywhere(x: Any, path: str = "") -> List[dict]:
    found: List[dict] = []
    if isinstance(x, dict):
        for k, v in x.items():
            p = f"{path}.{k}" if path else k
            if k == "ue_list" and isinstance(v, list):
                found.append({"path": p, "ue_list": v})
            found.extend(find_ue_lists_anywhere(v, p))
    elif isinstance(x, list):
        for i, it in enumerate(x):
            p = f"{path}[{i}]"
            found.extend(find_ue_lists_anywhere(it, p))
    return found

def flatten_ue_lists_found(ue_lists_found: List[dict]) -> List[dict]:
    flat: List[dict] = []
    for snap in ue_lists_found:
        pth = snap.get("path")
        ue_list = snap.get("ue_list", [])
        if not isinstance(ue_list, list):
            continue
        for ue in ue_list:
            if isinstance(ue, dict):
                u = dict(ue)
                u["_ue_list_path"] = pth
                flat.append(u)
    return flat

def top_level_key_histogram(packets: List[dict]) -> Dict[str, int]:
    h: Dict[str, int] = {}
    for pkt in packets:
        if not isinstance(pkt, dict):
            continue
        for k in pkt.keys():
            h[k] = h.get(k, 0) + 1
    return h

def render_dashboard(sec: int,
                     tick_ts: float,
                     drift_ms: float,
                     fh_rx: float, fh_tx: float,
                     fh_if_rx: float, fh_if_tx: float,
                     fh_source: str,
                     proc: Dict[str, Any],
                     udp_seen: int,
                     json_ok: int,
                     ue_entries: int,
                     key_hist: Dict[str, int],
                     out_file: str) -> None:
    ts_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(tick_ts))

    cpu_sum = float(proc.get("GNB_cpu_percent_sum", 0.0))
    cpu_norm = float(proc.get("GNB_cpu_percent_norm_0_100", 0.0))
    mem_pct = float(proc.get("GNB_mem_percent_sum", 0.0))
    proc_count = int(proc.get("GNB_proc_count", 0))

    rss = float(proc.get("GNB_rss_bytes", 0.0))
    ram_pct = float(proc.get("SYS_ram_percent", 0.0))
    sys_power = float(proc.get("SYS_power_watts", 0.0))

    fh_rx_p = _update_peak("fh_rx", fh_rx)
    fh_tx_p = _update_peak("fh_tx", fh_tx)
    cpu_sum_p = _update_peak("cpu_sum", cpu_sum)
    cpu_norm_p = _update_peak("cpu_norm", cpu_norm)
    mem_pct_p = _update_peak("mem_pct", mem_pct)
    power_p = _update_peak("power_w", sys_power)
    ue_p = _update_peak("ue_entries", float(ue_entries))

    key_line = ", ".join([f"{k}:{v}" for k, v in sorted(key_hist.items(), key=lambda kv: (-kv[1], kv[0]))[:6]])
    if not key_line:
        key_line = "(none)"

    lines: List[str] = []
    lines.append("┌──────────────────────────────────────────────────────────────────────────────┐")
    lines.append(
        f"│ ocuduRAN DU Collector  | MODE={MODE:<4} | t={sec:>3d}/{RUN_DURATION}s | {ts_str} | drift={drift_ms:6.1f} ms │"
    )
    lines.append("└──────────────────────────────────────────────────────────────────────────────┘")

    lines.append("")
    lines.append(f"=== FH THROUGHPUT ON THE WIRE (Mbps, {fh_source}) ===")
    lines.append(f" FH {FH_INTERFACE} vf{FH_VF_INDEX}  TX(DL) {_fmt_mbps(fh_tx)} {_maybe_bar(fh_tx, fh_tx_p)}")
    lines.append(f" FH {FH_INTERFACE} vf{FH_VF_INDEX}  RX(UL) {_fmt_mbps(fh_rx)} {_maybe_bar(fh_rx, fh_rx_p)}")
    lines.append(f"   secondary ifstat (PF kernel only): TX {fh_if_tx:7.1f}  RX {fh_if_rx:7.1f} Mbps")

    lines.append("")
    lines.append("=== UDP (this second) ===")
    lines.append(f" Packets seen: {udp_seen} | JSON OK: {json_ok}")
    lines.append(f" UE entries found (any ue_list): {ue_entries} {_maybe_bar(float(ue_entries), ue_p)}")
    lines.append(f" Top-level keys (sample): {key_line}")

    lines.append("")
    lines.append("=== Framework (OCUDU DU) ===")
    lines.append(f" Proc count: {proc_count}")
    lines.append(f" CPU sum :   {cpu_sum:8.1f} % {_maybe_bar(cpu_sum, cpu_sum_p)}")
    lines.append(f" CPU norm:   {cpu_norm:8.1f} % {_maybe_bar(cpu_norm, cpu_norm_p)}")
    lines.append(f" MEM sum:    {mem_pct:8.2f} % {_maybe_bar(mem_pct, mem_pct_p)}")
    lines.append(f" RSS total:  {_fmt_bytes(rss)}")
    lines.append(f" SYS RAM:    {ram_pct:5.1f}%")
    lines.append(f" SYS Power:  {sys_power:8.2f} W {_maybe_bar(sys_power, power_p)}")

    lines.append("")
    lines.append(f" Output file: {out_file}")
    lines.append(" (saved locally only)")
    lines.append("")
    lines.append("CTRL+C to stop early — partial file will be discarded.")

    ansi_home_clear_to_end()
    sys.stdout.write("\n".join(lines))
    sys.stdout.flush()

def _signal_handler(sig, frame):
    global terminate, interrupted
    interrupted = True
    terminate = True
    print(f"\n[INTERRUPT] Received signal {sig}. Stopping early...", flush=True)

def main() -> None:
    global terminate, interrupted

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    if not _ifstat_available():
        print("[ERROR] ifstat not found. Install: sudo apt update && sudo apt install -y ifstat")
        sys.exit(1)

    print(f"[INFO] Selected MODE      : {MODE}")
    print(f"[INFO] Local directory    : {local_directory}")
    print(f"[INFO] Base filename      : {base_filename}")
    print(f"[INFO] UDP server on      : {UDP_IP}:{UDP_PORT}")

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 * 1024 * 1024)
    sock.bind((UDP_IP, UDP_PORT))
    sock.settimeout(0.05)

    print("[INFO] SO_RCVBUF =", sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF))
    print("[INFO] CPU_COUNT =", CPU_COUNT)

    filename = get_next_filename()
    print(f"[INFO] Output file        : {filename}")
    print(f"[INFO] Logging exactly    : {RUN_DURATION} blocks (1 per second)")
    print(f"[INFO] FH interface       : {FH_INTERFACE}")

    start_mono = time.monotonic()
    start_wall = time.time()
    completed_normally = False

    for p in _find_target_procs():
        _prime_cpu_percent(p)
    _system_disk_rates()

    ifr = IfstatReader(FH_INTERFACE)
    ifr.start()

    wire = WireRate(FH_INTERFACE, FH_VF_INDEX)
    wire.sample()
    print(f"[INFO] FH wire source     : {wire.source}"
          + ("" if wire.source == "vf_hw_counters"
             else "  (WARNING: VF counters not available -> DPDK traffic will read ~0)"))

    if SHOW_DASHBOARD and HIDE_CURSOR:
        ansi_hide_cursor()
    if SHOW_DASHBOARD:
        ansi_home_clear_to_end()

    try:
        with open(filename, "a") as f:
            for sec in range(1, RUN_DURATION + 1):
                if terminate:
                    break

                tick_end = start_mono + sec

                udp_packets_seen = 0
                json_ok = 0
                all_packets_this_second: List[dict] = []

                while True:
                    if terminate:
                        break

                    remaining = tick_end - time.monotonic()
                    if remaining <= 0:
                        break

                    sock.settimeout(min(0.05, remaining))
                    try:
                        data, _ = sock.recvfrom(65535)
                        udp_packets_seen += 1
                        try:
                            obj = json.loads(data.decode("utf-8"))
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            continue
                        if isinstance(obj, dict):
                            json_ok += 1
                            all_packets_this_second.append(obj)
                    except socket.timeout:
                        pass

                if terminate:
                    break

                ue_lists_found: List[dict] = []
                for pkt in all_packets_this_second:
                    ue_lists_found.extend(find_ue_lists_anywhere(pkt))

                ue_flat_found = flatten_ue_lists_found(ue_lists_found)
                key_hist = top_level_key_histogram(all_packets_this_second)

                fh_rx, fh_tx = wire.sample()
                fh_if_rx, fh_if_tx = ifr.get()

                proc_metrics = get_process_aggregate_metrics()
                proc_metrics["seconds"] = int(sec)
                proc_metrics["unix_time"] = float(time.time())
                proc_metrics["since_start_s"] = float(time.time() - start_wall)

                net_metrics = {
                    "ul_fh_Mbps": float(fh_rx),
                    "dl_fh_Mbps": float(fh_tx),
                    "ul_fh_ifstat_Mbps": float(fh_if_rx),
                    "dl_fh_ifstat_Mbps": float(fh_if_tx),
                    "fh_wire_source": wire.source,
                    "fh_interface": FH_INTERFACE,
                    "fh_vf_index": FH_VF_INDEX,
                }

                json_obj: Dict[str, Any] = {
                    "collector_mode": MODE,
                    **({"host_info": host_info(_find_target_procs())} if sec == 1 else {}),
                    "collector_timestamp": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()),
                    "seconds": int(sec),
                    "udp_packets_seen_this_second": int(udp_packets_seen),
                    "udp_json_ok_this_second": int(json_ok),
                    "udp_all_packets_this_second": all_packets_this_second,
                    "udp_ue_lists_found_this_second": ue_lists_found,
                    "udp_ue_flat_found_this_second": ue_flat_found,
                    "udp_top_level_key_histogram_this_second": key_hist,
                    "framework_metrics": proc_metrics,
                    "net_metrics": net_metrics,
                }

                if SHOW_DASHBOARD:
                    now_mono = time.monotonic()
                    drift_ms = (now_mono - tick_end) * 1000.0
                    render_dashboard(
                        sec=sec,
                        tick_ts=float(time.time()),
                        drift_ms=drift_ms,
                        fh_rx=fh_rx,
                        fh_tx=fh_tx,
                        fh_if_rx=fh_if_rx,
                        fh_if_tx=fh_if_tx,
                        fh_source=wire.source,
                        proc=proc_metrics,
                        udp_seen=udp_packets_seen,
                        json_ok=json_ok,
                        ue_entries=len(ue_flat_found),
                        key_hist=key_hist,
                        out_file=filename,
                    )

                json.dump(json_obj, f)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())

            if not terminate:
                completed_normally = True

    except KeyboardInterrupt:
        interrupted = True
        terminate = True
    except Exception as e:
        if SHOW_DASHBOARD:
            ansi_home_clear_to_end()
        print(f"\n[ERROR] Unexpected exception: {e}")
    finally:
        try:
            ifr.stop()
        except Exception:
            pass
        try:
            sock.close()
        except Exception:
            pass
        if SHOW_DASHBOARD and HIDE_CURSOR:
            ansi_show_cursor()
        sys.stdout.write("\n")
        sys.stdout.flush()

    if not completed_normally:
        print("\n[WARNING] Test did not finish normally -> file will NOT be saved.")
        cleanup_partial_files(filename)
        print("[DONE] Partial run discarded.")
        return

    print("\n[FINALIZE] Test finished normally. Fixing file...")
    fixed = fix_json_file(filename)
    if fixed:
        try:
            rows = json.load(open(fixed))[1:]
            n = max(len(rows), 1)
            avg = lambda k: sum(float(r["net_metrics"].get(k, 0.0)) for r in rows) / n
            print("-" * 70)
            print(f"[RESULT] FH DL on the wire : {avg('dl_fh_Mbps'):8.1f} Mbps  (PRIMARY, {rows[0]['net_metrics'].get('fh_wire_source')})")
            print(f"[RESULT] FH UL on the wire : {avg('ul_fh_Mbps'):8.1f} Mbps")
            print(f"[RESULT] FH DL ifstat      : {avg('dl_fh_ifstat_Mbps'):8.1f} Mbps  (PF kernel only)")
            favg = lambda k: sum(float(r["framework_metrics"].get(k, 0.0) or 0.0) for r in rows) / n
            aff = rows[-1]["framework_metrics"].get("GNB_affinity", "?") if rows else "?"
            print(f"[RESULT] gNB cores used    : {favg('GNB_cores_used'):8.2f}    (CPU threads; = sum / 100)")
            print(f"[RESULT] gNB CPU of alloc. : {favg('GNB_cpu_percent_of_affinity'):8.1f} %  (allocated CPUs {aff})")
            print(f"[RESULT] gNB CPU of isol.  : {favg('GNB_cpu_percent_of_isolated'):8.1f} %  (isolated CPUs {_cpu_list_str(ISOLATED_CPUS)})")
            print(f"[RESULT] isolated CPUs load: {favg('SYS_isolated_cpu_avg_percent'):8.1f} %  (avg of the isolated CPUs, all processes)")
            print(f"[RESULT] SYS power         : {favg('SYS_power_watts'):8.1f} W  (CPU package, RAPL)")
            print("-" * 70)
        except Exception as e:
            print(f"[WARN] Could not compute summary: {e}")
    if fixed:
        print(f"[DONE] Saved locally: {fixed}")
    else:
        print("[WARNING] No valid fixed JSON produced.")
        cleanup_partial_files(filename)

if __name__ == "__main__":
    main()
