#!/usr/bin/env python3
"""
OAI O-DU (disaggregated) - metric collector (Server 3).
Records RAN metrics, CPU usage, and fronthaul rate every 1 s.
"""

import glob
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

BASE_RESULTS = "./results"

CASES = {
    "DL": {
        "local_directory": f"{BASE_RESULTS}/1_DL/2_OAI/2_disagg/1_RAN/",
        "base_filename": "durantaRAN_DL_Disaggregated_du_metrics_collect_macstats_",
        "gnb_log_dir": f"{BASE_RESULTS}/1_DL/2_OAI/2_disagg/4_channel",
    },
    "UL": {
        "local_directory": f"{BASE_RESULTS}/2_UL/2_OAI/2_disagg/1_RAN/",
        "base_filename": "durantaRAN_UL_Disaggregated_du_metrics_collect_macstats_",
        "gnb_log_dir": f"{BASE_RESULTS}/2_UL/2_OAI/2_disagg/4_channel",
    },
    "BASELINE": {
        "local_directory": f"{BASE_RESULTS}/3_BASELINE/2_OAI/2_disagg/1_RAN/",
        "base_filename": "durantaRAN_BASELINE_Disaggregated_du_metrics_collect_macstats_",
        "gnb_log_dir": f"{BASE_RESULTS}/3_BASELINE/2_OAI/2_disagg/4_channel",
    },
}

if MODE not in CASES:
    raise ValueError(f"Invalid MODE='{MODE}'. Valid modes: {list(CASES.keys())}")

local_directory = CASES[MODE]["local_directory"]
base_filename = CASES[MODE]["base_filename"]
GNB_LOG_DIR = CASES[MODE]["gnb_log_dir"]

CURRENT_RUN_POINTER = "/tmp/duranta_du_current_run"
MAC_STATS_NAME = "nrMAC_stats.log"
L1_STATS_NAME = "nrL1_stats.log"
FALLBACK_MAX_AGE_S = 30
STALE_FILE_S = 5.0
STORE_RAW_MAC_STATS = True
STORE_RAW_L1_STATS = True

extension = ".json"

FH_INTERFACE = "enp193s0f1np1"
FH_VF_INDEX = 0
RUN_DURATION = 72

SHOW_DASHBOARD = True
SHOW_BARS = True
BAR_WIDTH = 28
PEAK_DECAY = 0.985
HIDE_CURSOR = True

MATCH_CMDLINE_REGEX = re.compile(r"^\S*nr-softmodem(\s|$)")
MATCH_COMM_WHITELIST = {"nr-softmodem"}

AUX_GROUPS = {
    "RIC": re.compile(r"(^|/)nearRT-RIC$"),
    "XAPP": re.compile(r"(^|/)xapp_[A-Za-z0-9_]+$"),
}

CPU_COUNT = psutil.cpu_count(logical=True) or 1

_prev_energy_joules: Optional[float] = None
_prev_energy_time: Optional[float] = None

_prev_proc_io: Dict[int, Dict[str, float]] = {}
_cpu_primed_pids: set[int] = set()
_proc_cache: Dict[int, psutil.Process] = {}
_aux_cache: Dict[int, psutil.Process] = {}

_prev_sys_disk: Optional[Dict[str, float]] = None
_prev_sys_disk_t: Optional[float] = None

_peaks: Dict[str, float] = {
    "fh_rx": 1.0, "fh_tx": 1.0, "fh_if_rx": 1.0, "fh_if_tx": 1.0,
    "cpu_sum": 1.0, "cpu_norm": 1.0, "mem_pct": 1.0,
    "gnb_r_mbs": 1.0, "gnb_w_mbs": 1.0, "sys_r_mbs": 1.0, "sys_w_mbs": 1.0,
    "power_w": 1.0,
    "ue_entries": 1.0,
    "mac_dl": 1.0, "mac_ul": 1.0,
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

def get_aux_metrics() -> Dict[str, float]:
    out: Dict[str, float] = {}
    for g in AUX_GROUPS:
        out[f"{g}_proc_count"] = 0.0
        out[f"{g}_cpu_percent_sum"] = 0.0
        out[f"{g}_rss_bytes"] = 0.0
    live = set()
    for info in psutil.process_iter(["pid", "cmdline"]):
        try:
            cmd = info.info.get("cmdline") or []
            if not cmd:
                continue
            exe = cmd[0]
            for g, rx in AUX_GROUPS.items():
                if not rx.search(exe):
                    continue
                pid = info.info["pid"]
                live.add(pid)
                p = _aux_cache.get(pid)
                if p is None:
                    p = psutil.Process(pid)
                    _aux_cache[pid] = p
                    p.cpu_percent(interval=None)
                    cpu = 0.0
                else:
                    cpu = float(p.cpu_percent(interval=None))
                out[f"{g}_proc_count"] += 1
                out[f"{g}_cpu_percent_sum"] += cpu
                out[f"{g}_rss_bytes"] += float(p.memory_info().rss)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    for pid in [p for p in _aux_cache if p not in live]:
        _aux_cache.pop(pid, None)
    return out

RE_UE_HDR = re.compile(r"^UE RNTI ([0-9a-fA-F]{4})\b(.*)$")
RE_UE_LINE = re.compile(r"^UE ([0-9a-fA-F]{4}):\s*(.*)$")

def _grab(pattern: str, text: str, cast=float, group: int = 1) -> Optional[Any]:
    m = re.search(pattern, text)
    if not m:
        return None
    try:
        return cast(m.group(group))
    except Exception:
        return None

def parse_mac_stats(text: str) -> List[Dict[str, Any]]:
    ues: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    seen_ue = False

    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            break
        m = RE_UE_HDR.match(line)
        if m:
            rnti = m.group(1).lower()
            rest = m.group(2)
            seen_ue = True
            if rnti in ues:
                break
            ue: Dict[str, Any] = {"rnti": rnti, "lines": [line]}
            ue["cu_ue_id"] = _grab(r"CU-UE-ID\s+(\d+)", rest, int)
            ue["sync"] = "out-of-sync" if "out-of-sync" in rest else ("in-sync" if "in-sync" in rest else None)
            ue["ph_dB"] = _grab(r"\bPH\s+(-?\d+)", rest, int)
            ue["pcmax_dBm"] = _grab(r"PCMAX\s+(-?\d+)", rest, int)
            ue["rsrp_avg_dBm"] = _grab(r"RSRP\s+(-?\d+)", rest, int)
            ue["rsrp_meas"] = _grab(r"\((\d+)\s*meas\)", rest, int)
            ues[rnti] = ue
            order.append(rnti)
            continue

        m = RE_UE_LINE.match(line)
        if not m:
            if seen_ue:
                break
            continue
        rnti, body = m.group(1).lower(), m.group(2)
        ue = ues.get(rnti)
        if ue is None:
            ue = {"rnti": rnti, "lines": []}
            ues[rnti] = ue
            order.append(rnti)
        seen_ue = True
        ue["lines"].append(line)

        if body.startswith("CQI") or body.startswith("CSI"):
            ue["cqi"] = _grab(r"CQI\s+(\d+)", body, int)
            ue["ri"] = _grab(r"\bRI\s+(\d+)", body, int)
            pm = re.search(r"PMI\s*\((\d+),\s*(\d+)\)", body)
            ue["pmi_x1"] = int(pm.group(1)) if pm else None
            ue["pmi_x2"] = int(pm.group(2)) if pm else None
        elif body.startswith("dlsch_rounds"):
            r = re.search(r"dlsch_rounds\s+(\d+)/(\d+)/(\d+)/(\d+)", body)
            ue["dl_rounds"] = [int(x) for x in r.groups()] if r else None
            ue["dl_errors"] = _grab(r"dlsch_errors\s+(\d+)", body, int)
            ue["pucch0_dtx"] = _grab(r"pucch0_DTX\s+(\d+)", body, int)
            ue["dl_bler"] = _grab(r"BLER\s+([-\d.eE+]+)", body, float)
            ue["dl_mcs_table"] = _grab(r"MCS\s*\((\d+)\)", body, int)
            ue["dl_mcs"] = _grab(r"MCS\s*\(\d+\)\s*(\d+)", body, int)
            ue["dl_qm"] = _grab(r"\(Qm\s+(\d+)\)", body, int)
            ue["dl_pucch_snr_dB"] = _grab(r"\(SNR\s+(-?[\d.]+)", body, float)
            ue["dl_rssi"] = _grab(r"RSSI\s+(-?[\d.]+)", body, float)
            ue["dl_cce_fail"] = _grab(r"CCE fail\s+(\d+)", body, int)
        elif body.startswith("ulsch_rounds"):
            r = re.search(r"ulsch_rounds\s+(\d+)/(\d+)/(\d+)/(\d+)", body)
            ue["ul_rounds"] = [int(x) for x in r.groups()] if r else None
            ue["ul_dtx"] = _grab(r"ulsch_DTX\s+(\d+)", body, int)
            ue["ul_errors"] = _grab(r"ulsch_errors\s+(\d+)", body, int)
            ue["ul_bler"] = _grab(r"BLER\s+([-\d.eE+]+)", body, float)
            ue["ul_mcs_table"] = _grab(r"MCS\s*\((\d+)\)", body, int)
            ue["ul_mcs"] = _grab(r"MCS\s*\(\d+\)\s*(\d+)", body, int)
            ue["ul_qm"] = _grab(r"Qm\s+(\d+)", body, int)
            ue["ul_delta_mcs_dB"] = _grab(r"deltaMCS\s+(-?\d+)", body, int)
            ue["ul_nprb"] = _grab(r"NPRB\s+(\d+)", body, int)
            ue["ul_snr_dB"] = _grab(r"SNR\s+(-?[\d.]+)", body, float)
            ue["ul_snr_offset_dB"] = _grab(r"SNR\s+-?[\d.]+\s*\(([-+]?[\d.]+)\)", body, float)
            ue["ul_rssi"] = _grab(r"RSSI\s+(-?[\d.]+)", body, float)
            ue["ul_cce_fail"] = _grab(r"CCE fail\s+(\d+)", body, int)
        elif body.startswith("MAC:"):
            ue["mac_tx_bytes"] = _grab(r"TX\s+(\d+)", body, int)
            ue["mac_rx_bytes"] = _grab(r"RX\s+(\d+)", body, int)
        elif body.startswith("LCID") and "goodput" in body:
            lc = re.match(r"LCID\s+([\d,\s]+?),\s*goodput", body)
            ue["lcids"] = [int(x) for x in lc.group(1).replace(" ", "").split(",") if x] if lc else None
            ue["goodput_dl_Mbps"] = _grab(r"goodput DL\s+(-?[\d.]+)", body, float)
            ue["goodput_ul_Mbps"] = _grab(r"UL\s+(-?[\d.]+)\s*Mbps", body, float)
        elif body.startswith("LCID"):
            lm = re.search(r"LCID\s+(\d+):\s*TX\s+(\d+)\s+RX\s+(\d+)", body)
            if lm:
                ue.setdefault("lcid_bytes", {})[lm.group(1)] = {"tx": int(lm.group(2)), "rx": int(lm.group(3))}

    return [ues[r] for r in order]

class OaiMacStatsReader:

    def __init__(self) -> None:
        self.path: Optional[str] = None
        self.run_dir: Optional[str] = None
        self._last_mtime: Optional[float] = None
        self._snap: Dict[str, Tuple[int, int, float]] = {}
        self._rate: Dict[str, Tuple[float, float]] = {}

    def _from_pointer(self) -> Optional[str]:
        try:
            with open(CURRENT_RUN_POINTER) as f:
                d = f.read().strip()
            p = os.path.join(d, MAC_STATS_NAME)
            return p if os.path.isfile(p) else None
        except Exception:
            return None

    def _from_fallback(self) -> Optional[str]:
        cands = glob.glob(os.path.join(GNB_LOG_DIR, "*", MAC_STATS_NAME))
        cands = [c for c in cands if time.time() - os.path.getmtime(c) <= FALLBACK_MAX_AGE_S]
        return max(cands, key=os.path.getmtime) if cands else None

    def locate(self) -> Optional[str]:
        if self.path and os.path.isfile(self.path):
            return self.path
        p = self._from_pointer() or self._from_fallback()
        if p != self.path:
            self._snap.clear()
            self._rate.clear()
            self._last_mtime = None
        self.path = p
        self.run_dir = os.path.dirname(p) if p else None
        return p

    @staticmethod
    def _read_text(path: Optional[str]) -> Optional[str]:
        if not path:
            return None
        try:
            with open(path, "r", errors="replace") as f:
                return f.read()
        except Exception:
            return None

    def sample(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "oai_mac_stats_file": None,
            "oai_mac_stats_file_age_s": None,
            "oai_mac_stats_updated": False,
            "oai_mac_stats_stale": True,
            "oai_ue_count": 0,
            "oai_ue_list": [],
            "oai_mac_dl_Mbps_total": 0.0,
            "oai_mac_ul_Mbps_total": 0.0,
        }
        path = self.locate()
        if not path:
            return out
        try:
            mtime = os.path.getmtime(path)
        except OSError:
            self.path = None
            return out
        text = self._read_text(path) or ""
        updated = self._last_mtime is None or mtime != self._last_mtime
        self._last_mtime = mtime

        ues = parse_mac_stats(text)
        dl_tot = ul_tot = 0.0
        live = set()
        for ue in ues:
            rnti = ue["rnti"]
            live.add(rnti)
            tx, rx = ue.get("mac_tx_bytes"), ue.get("mac_rx_bytes")
            if tx is not None and rx is not None and updated:
                prev = self._snap.get(rnti)
                if prev is not None and mtime > prev[2]:
                    dt = mtime - prev[2]
                    if tx >= prev[0] and rx >= prev[1]:
                        self._rate[rnti] = ((tx - prev[0]) * 8.0 / dt / 1e6,
                                            (rx - prev[1]) * 8.0 / dt / 1e6)
                    else:
                        self._rate[rnti] = (0.0, 0.0)
                self._snap[rnti] = (tx, rx, mtime)
            if tx is not None and rx is not None:
                dl, ul = self._rate.get(rnti, (0.0, 0.0))
                ue["mac_rate_source"] = "mac_bytes"
            else:

                dl = float(ue.get("goodput_dl_Mbps") or 0.0)
                ul = float(ue.get("goodput_ul_Mbps") or 0.0)
                ue["mac_rate_source"] = "oai_goodput"
            ue["dl_mac_Mbps"] = float(dl)
            ue["ul_mac_Mbps"] = float(ul)
            r0 = (ue.get("dl_rounds") or [0])[0]
            ue["dl_retx_ratio"] = (sum((ue.get("dl_rounds") or [0])[1:]) / r0) if r0 else None
            u0 = (ue.get("ul_rounds") or [0])[0]
            ue["ul_retx_ratio"] = (sum((ue.get("ul_rounds") or [0])[1:]) / u0) if u0 else None
            dl_tot += dl
            ul_tot += ul
        for r in [r for r in self._snap if r not in live]:
            self._snap.pop(r, None)
            self._rate.pop(r, None)

        age = max(0.0, time.time() - mtime)
        out.update({
            "oai_mac_stats_file": path,
            "oai_mac_stats_file_age_s": round(age, 3),
            "oai_mac_stats_updated": bool(updated),
            "oai_mac_stats_stale": bool(age > STALE_FILE_S),
            "oai_ue_count": len(ues),
            "oai_ue_list": ues,
            "oai_mac_dl_Mbps_total": float(dl_tot),
            "oai_mac_ul_Mbps_total": float(ul_tot),
        })
        if STORE_RAW_MAC_STATS:
            out["oai_mac_stats_raw"] = text
        if STORE_RAW_L1_STATS and self.run_dir:
            out["oai_l1_stats_raw"] = self._read_text(os.path.join(self.run_dir, L1_STATS_NAME))
        return out

def _v(x: Any, fmt: str = "{}", none: str = "-") -> str:
    return none if x is None else fmt.format(x)

def render_dashboard(sec: int,
                     tick_ts: float,
                     drift_ms: float,
                     fh_rx: float, fh_tx: float,
                     fh_if_rx: float, fh_if_tx: float,
                     fh_source: str,
                     proc: Dict[str, Any],
                     mac: Dict[str, Any],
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
    mac_dl = float(mac.get("oai_mac_dl_Mbps_total", 0.0))
    mac_ul = float(mac.get("oai_mac_ul_Mbps_total", 0.0))
    mac_dl_p = _update_peak("mac_dl", mac_dl)
    mac_ul_p = _update_peak("mac_ul", mac_ul)

    lines: List[str] = []
    lines.append("┌──────────────────────────────────────────────────────────────────────────────┐")
    lines.append(
        f"│ durantaRAN DU Collector  | MODE={MODE:<4} | t={sec:>3d}/{RUN_DURATION}s | {ts_str} | drift={drift_ms:6.1f} ms │"
    )
    lines.append("└──────────────────────────────────────────────────────────────────────────────┘")

    lines.append("")
    lines.append(f"=== FH THROUGHPUT ON THE WIRE (Mbps, {fh_source}) ===")
    lines.append(f" FH {FH_INTERFACE} vf{FH_VF_INDEX}  TX(DL) {_fmt_mbps(fh_tx)} {_maybe_bar(fh_tx, fh_tx_p)}")
    lines.append(f" FH {FH_INTERFACE} vf{FH_VF_INDEX}  RX(UL) {_fmt_mbps(fh_rx)} {_maybe_bar(fh_rx, fh_rx_p)}")
    lines.append(f"   secondary ifstat (PF kernel only): TX {fh_if_tx:7.1f}  RX {fh_if_rx:7.1f} Mbps")

    lines.append("")
    lines.append("=== OAI MAC (nrMAC_stats.log) ===")
    fpath = mac.get("oai_mac_stats_file")
    if not fpath:
        lines.append(" nrMAC_stats.log NOT FOUND (launcher pointer / 4_channel) — is nr-softmodem running?")
    else:
        age = mac.get("oai_mac_stats_file_age_s")
        flag = "  STALE!" if mac.get("oai_mac_stats_stale") else ""
        lines.append(f" File: .../{os.path.basename(os.path.dirname(fpath))}/{MAC_STATS_NAME}  age {_v(age, '{:.1f}')} s{flag}")
    lines.append(f" MAC DL total {_fmt_mbps(mac_dl)} {_maybe_bar(mac_dl, mac_dl_p)}")
    lines.append(f" MAC UL total {_fmt_mbps(mac_ul)} {_maybe_bar(mac_ul, mac_ul_p)}")
    ues = mac.get("oai_ue_list") or []
    lines.append(f" UEs: {len(ues)}")
    for ue in ues[:4]:
        lines.append(
            f"  {ue['rnti']} {_v(ue.get('sync'))} RSRP {_v(ue.get('rsrp_avg_dBm'))} PH {_v(ue.get('ph_dB'))} "
            f"CQI {_v(ue.get('cqi'))} RI {_v(ue.get('ri'))}"
        )
        lines.append(
            f"     DL {ue.get('dl_mac_Mbps', 0.0):7.1f} Mbps MCS {_v(ue.get('dl_mcs'))} "
            f"BLER {_v(ue.get('dl_bler'), '{:.3f}')} err {_v(ue.get('dl_errors'))} | "
            f"UL {ue.get('ul_mac_Mbps', 0.0):6.1f} Mbps MCS {_v(ue.get('ul_mcs'))} "
            f"SNR {_v(ue.get('ul_snr_dB'), '{:.1f}')} BLER {_v(ue.get('ul_bler'), '{:.3f}')}"
        )

    lines.append("")
    lines.append("=== Framework (nr-softmodem DU) ===")
    lines.append(f" Proc count: {proc_count}")
    lines.append(f" CPU sum :   {cpu_sum:8.1f} % {_maybe_bar(cpu_sum, cpu_sum_p)}")
    lines.append(f" CPU norm:   {cpu_norm:8.1f} % {_maybe_bar(cpu_norm, cpu_norm_p)}")
    lines.append(f" MEM sum:    {mem_pct:8.2f} % {_maybe_bar(mem_pct, mem_pct_p)}")
    lines.append(f" RSS total:  {_fmt_bytes(rss)}")
    lines.append(f" SYS RAM:    {ram_pct:5.1f}%")
    lines.append(f" SYS Power:  {sys_power:8.2f} W {_maybe_bar(sys_power, power_p)}")
    lines.append(
        f" nearRT-RIC: {proc.get('RIC_cpu_percent_sum', 0.0):6.1f} % ({int(proc.get('RIC_proc_count', 0))} proc) | "
        f"xApp: {proc.get('XAPP_cpu_percent_sum', 0.0):6.1f} % ({int(proc.get('XAPP_proc_count', 0))} proc)"
    )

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

def print_summary(path: str) -> None:
    rows = json.load(open(path))[1:]
    n = max(len(rows), 1)

    def avg(section: str, k: str) -> float:
        return sum(float((r.get(section) or {}).get(k) or 0.0) for r in rows) / n

    def avg_top(k: str) -> float:
        return sum(float(r.get(k) or 0.0) for r in rows) / n

    def avg_ue(k: str) -> Optional[float]:
        vals = [float(u[k]) for r in rows for u in (r.get("oai_ue_list") or []) if u.get(k) is not None]
        return sum(vals) / len(vals) if vals else None

    src = (rows[0].get("net_metrics") or {}).get("fh_wire_source") if rows else "?"
    print("-" * 70)
    print(f"[RESULT] FH DL on the wire : {avg('net_metrics', 'dl_fh_Mbps'):8.1f} Mbps  (PRIMARY, {src})")
    print(f"[RESULT] FH UL on the wire : {avg('net_metrics', 'ul_fh_Mbps'):8.1f} Mbps")
    print(f"[RESULT] FH DL ifstat      : {avg('net_metrics', 'dl_fh_ifstat_Mbps'):8.1f} Mbps  (PF kernel only)")
    print(f"[RESULT] MAC DL (all UEs)  : {avg_top('oai_mac_dl_Mbps_total'):8.1f} Mbps")
    print(f"[RESULT] MAC UL (all UEs)  : {avg_top('oai_mac_ul_Mbps_total'):8.1f} Mbps")
    for k, label, fmt in (("dl_mcs", "DL MCS", "{:8.1f}"), ("dl_bler", "DL BLER", "{:8.4f}"),
                          ("ri", "RI", "{:8.2f}"), ("cqi", "CQI", "{:8.2f}"),
                          ("ul_mcs", "UL MCS", "{:8.1f}"), ("ul_snr_dB", "UL SNR dB", "{:8.1f}"),
                          ("ul_bler", "UL BLER", "{:8.4f}")):
        v = avg_ue(k)
        print(f"[RESULT] {label:<17} : {fmt.format(v) if v is not None else '       -'}")
    aff = (rows[-1].get("framework_metrics") or {}).get("GNB_affinity", "?") if rows else "?"
    print(f"[RESULT] gNB cores used    : {avg('framework_metrics', 'GNB_cores_used'):8.2f}    (CPU threads; = sum / 100)")
    print(f"[RESULT] gNB CPU of alloc. : {avg('framework_metrics', 'GNB_cpu_percent_of_affinity'):8.1f} %  (allocated CPUs {aff})")
    print(f"[RESULT] gNB CPU of isol.  : {avg('framework_metrics', 'GNB_cpu_percent_of_isolated'):8.1f} %  (isolated CPUs {_cpu_list_str(ISOLATED_CPUS)})")
    print(f"[RESULT] isolated CPUs load: {avg('framework_metrics', 'SYS_isolated_cpu_avg_percent'):8.1f} %  (avg of the isolated CPUs, all processes)")
    print(f"[RESULT] RIC / xApp CPU    : {avg('framework_metrics', 'RIC_cpu_percent_sum'):8.1f} % / "
          f"{avg('framework_metrics', 'XAPP_cpu_percent_sum'):.1f} %")
    print(f"[RESULT] SYS power         : {avg('framework_metrics', 'SYS_power_watts'):8.1f} W")
    stale = sum(1 for r in rows if r.get("oai_mac_stats_stale"))
    if stale:
        print(f"[WARN]   {stale} second(s) had a stale/missing nrMAC_stats.log")
    print("-" * 70)

def main() -> None:
    global terminate, interrupted

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    if not _ifstat_available():
        print("[ERROR] ifstat not found. Install: sudo apt update && sudo apt install -y ifstat")
        sys.exit(1)

    if os.geteuid() != 0:
        print("[WARN] Not root: io counters / USS of the root nr-softmodem will read 0. Run with sudo.")

    print(f"[INFO] Selected MODE      : {MODE}")
    print(f"[INFO] Local directory    : {local_directory}")
    print(f"[INFO] Base filename      : {base_filename}")
    print("[INFO] CPU_COUNT =", CPU_COUNT)

    mac_reader = OaiMacStatsReader()
    first = mac_reader.locate()
    print(f"[INFO] nrMAC_stats.log    : {first or 'NOT FOUND yet (will keep looking every second)'}")

    gnb_procs = _find_target_procs()
    print(f"[INFO] nr-softmodem procs : {[p.pid for p in gnb_procs] or 'NONE (is the gNB running?)'}")

    filename = get_next_filename()
    print(f"[INFO] Output file        : {filename}")
    print(f"[INFO] Logging exactly    : {RUN_DURATION} blocks (1 per second)")
    print(f"[INFO] FH interface       : {FH_INTERFACE}")

    start_mono = time.monotonic()
    start_wall = time.time()
    completed_normally = False

    for p in gnb_procs:
        _prime_cpu_percent(p)
    _system_disk_rates()
    get_aux_metrics()
    mac_reader.sample()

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
                while not terminate:
                    remaining = tick_end - time.monotonic()
                    if remaining <= 0:
                        break
                    time.sleep(min(0.05, remaining))

                if terminate:
                    break

                mac = mac_reader.sample()

                fh_rx, fh_tx = wire.sample()
                fh_if_rx, fh_if_tx = ifr.get()

                proc_metrics = get_process_aggregate_metrics()
                proc_metrics.update(get_aux_metrics())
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
                    **mac,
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
                        mac=mac,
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
            print_summary(fixed)
        except Exception as e:
            print(f"[WARN] Could not compute summary: {e}")
        print(f"[DONE] Saved locally: {fixed}")
    else:
        print("[WARNING] No valid fixed JSON produced.")
        cleanup_partial_files(filename)

if __name__ == "__main__":
    main()
