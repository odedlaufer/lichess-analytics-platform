"""Run one month end to end and measure what it took from the machine (Phase 5 budget).

    make measure M=2017-01 [TARGET=month-sliced]

While `make <TARGET> M=<month>` runs (its output stays on screen), a sampler records every
5 s the memory of each running container, the Docker VM's MemAvailable, the disk used inside
the Docker VM and the free space on this machine. Afterwards it prints: peak memory per
container, the lowest MemAvailable, out-of-memory kills that appeared in the VM's kernel log
during the run, the peak disk growth over the start (Docker VM and this machine) and its
ratio to the month's compressed size (the Phase 5 gate: < 1.5), and the reconciliation report.
The samples and the summary are kept in data/logs/measure-<month>.tsv / .json.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ops.months import validate_month

INTERVAL_S = 5.0
PROBE = "lichess-measure-probe"
UNITS = {
    "B": 1 / 2**20,
    **dict.fromkeys(("KiB", "kB", "KB"), 1 / 2**10),
    **dict.fromkeys(("MiB", "MB"), 1.0),
    **dict.fromkeys(("GiB", "GB"), float(2**10)),
    **dict.fromkeys(("TiB", "TB"), float(2**20)),
}
OOM_RE = re.compile(r"killed process|out of memory", re.IGNORECASE)
GATE_RATIO = 1.5  # PRD Phase 5 gate: peak disk < 1.5x the compressed month

Run = Callable[[list[str]], subprocess.CompletedProcess[str]]


def sh(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


def mib(usage: str) -> float:
    """MiB from the used part of `docker stats` MemUsage ('1.2GiB / 3.5GiB', '512KiB')."""
    used = usage.split("/")[0].strip()
    m = re.fullmatch(r"([\d.]+)\s*([kKMGT]?i?B)", used)
    if not m or m.group(2) not in UNITS:
        raise ValueError(f"unrecognised memory usage: {usage!r}")
    return float(m.group(1)) * UNITS[m.group(2)]


def container_key(name: str) -> str:
    """One key per one-shot container: lichess-spark-submit-run-3f2a -> ...-spark-submit-run."""
    return re.sub(r"-run-[0-9a-f]+$", "-run", name)


def host_free() -> int:
    return shutil.disk_usage(os.environ.get("DATA_DIR", ".")).free


def vm_used_bytes(df_out: str) -> int | None:
    """Used bytes of the Docker VM's disk from `df -kP /` inside a container."""
    lines = df_out.strip().splitlines()
    if len(lines) < 2:
        return None
    fields = lines[-1].split()
    return int(fields[2]) * 1024 if len(fields) >= 4 and fields[2].isdigit() else None


class Sampler:
    def __init__(
        self,
        path: Path,
        run: Run = sh,
        interval_s: float = INTERVAL_S,
        free: Callable[[], int] = host_free,
    ) -> None:
        self.path, self.run, self.interval_s, self.free = path, run, interval_s, free
        self.peaks: dict[str, float] = {}
        self.min_available: int | None = None
        self.samples = 0
        # disk: first value seen and the extreme since (VM used: max; host free: min)
        self.vm_used: tuple[int, int] | None = None
        self.host_free: tuple[int, int] | None = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> None:
        self.run(["docker", "rm", "-f", PROBE])
        self.run(["docker", "run", "-d", "--rm", "--name", PROBE, "alpine:3.20", "sleep", "1d"])
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text("time\tmem_available_mib\tcontainer\tmem_mib\n")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=30)
        self.run(["docker", "rm", "-f", PROBE])

    def sample(self) -> None:
        t = int(time.time())
        meminfo = self.run(["docker", "exec", PROBE, "cat", "/proc/meminfo"]).stdout
        avail = next(
            (
                int(line.split()[1]) // 1024
                for line in meminfo.splitlines()
                if line.startswith("MemAvailable:")
            ),
            None,
        )
        stats = self.run(
            ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"]
        ).stdout
        lines = []
        for row in stats.splitlines():
            if "\t" not in row:
                continue
            name, usage = row.split("\t", 1)
            if name in (PROBE, "--"):  # "--": a container that exited between listing and stats
                continue
            try:
                used = mib(usage)
            except ValueError:
                continue
            key = container_key(name)
            self.peaks[key] = max(self.peaks.get(key, 0.0), used)
            lines.append(f"{t}\t{avail if avail is not None else ''}\t{name}\t{used:.0f}\n")
        if avail is not None:
            self.min_available = (
                avail if self.min_available is None else min(self.min_available, avail)
            )
        vm_now = vm_used_bytes(self.run(["docker", "exec", PROBE, "df", "-kP", "/"]).stdout)
        if vm_now is not None:
            vm_first, vm_peak = self.vm_used or (vm_now, vm_now)
            self.vm_used = (vm_first, max(vm_peak, vm_now))
        host_now = self.free()
        host_first, host_low = self.host_free or (host_now, host_now)
        self.host_free = (host_first, min(host_low, host_now))
        self.samples += 1
        with self.path.open("a") as f:
            f.writelines(lines)

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.sample()
            except Exception as err:  # a missed sample must never stop the measured run
                print(f"MEASURE sample skipped: {err}")
            self._stop.wait(self.interval_s)


def kernel_oom_lines(run: Run = sh) -> list[str] | None:
    """OOM lines from the Docker VM's kernel log; None if the log cannot be read."""
    out = run(
        ["docker", "run", "--rm", "--privileged", "--pid=host", "alpine:3.20",
         "nsenter", "-t", "1", "-m", "--", "dmesg"]
    )  # fmt: skip
    if out.returncode != 0 or not out.stdout.strip():
        return None
    return [line for line in out.stdout.splitlines() if OOM_RE.search(line)]


def new_lines(before: list[str] | None, after: list[str] | None) -> list[str] | None:
    if before is None or after is None:
        return None
    seen = set(before)
    return [line for line in after if line not in seen]


def summary(
    month: str,
    target: str,
    exit_code: int,
    seconds: float,
    sampler: Sampler,
    ooms: list[str] | None,
    free_gib: float,
    compressed_bytes: int | None = None,
) -> dict[str, Any]:
    vm = sampler.vm_used[1] - sampler.vm_used[0] if sampler.vm_used else None
    host = sampler.host_free[0] - sampler.host_free[1] if sampler.host_free else None
    growth = max((g for g in (vm, host) if g is not None), default=None)
    ratio = round(growth / compressed_bytes, 2) if growth is not None and compressed_bytes else None
    return {
        "month": month,
        "target": target,
        "exit_code": exit_code,
        "minutes": round(seconds / 60, 1),
        "samples": sampler.samples,
        "peak_mib": {k: round(v) for k, v in sorted(sampler.peaks.items())},
        "peak_total_mib": round(sum(sampler.peaks.values())),
        "min_mem_available_mib": sampler.min_available,
        "oom_kills": ooms,
        "disk_free_gib": round(free_gib, 1),
        "vm_disk_growth_gib": None if vm is None else round(vm / 2**30, 1),
        "host_disk_growth_gib": None if host is None else round(host / 2**30, 1),
        "compressed_gib": None if not compressed_bytes else round(compressed_bytes / 2**30, 1),
        "peak_disk_ratio": ratio,
    }


def report(s: dict[str, Any]) -> str:
    lines = [f"MEASURE {s['month']} ({s['target']}): exit {s['exit_code']}, {s['minutes']} min"]
    lines.append("  peak memory per container (MiB):")
    lines += [f"    {k:<34} {v:>6}" for k, v in s["peak_mib"].items()]
    lines.append(f"    {'sum of peaks':<34} {s['peak_total_mib']:>6}")
    lines.append(f"  lowest MemAvailable in the Docker VM: {s['min_mem_available_mib']} MiB")
    oom = s["oom_kills"]
    if oom is None:
        lines.append("  OOM kills: kernel log not readable")
    else:
        lines.append(f"  OOM kills during the run: {len(oom)}")
        lines += [f"    {line}" for line in oom[-10:]]
    lines.append(f"  disk free: {s['disk_free_gib']} GiB")
    lines.append(
        f"  peak disk growth: Docker VM {s['vm_disk_growth_gib']} GiB, "
        f"this machine {s['host_disk_growth_gib']} GiB"
    )
    if s["peak_disk_ratio"] is not None:
        verdict = "OK" if s["peak_disk_ratio"] < GATE_RATIO else "OVER"
        lines.append(
            f"  peak disk / compressed size: {s['peak_disk_ratio']} "
            f"(of {s['compressed_gib']} GiB; gate < {GATE_RATIO}: {verdict})"
        )
    return "\n".join(lines)


def compressed_bytes(month: str) -> int | None:
    """The month's published file size (Content-Length from Lichess); None if unreachable.

    Not the slicer's chunk bytes: chunks are recompressed at level 3 and are ~1.5x larger.
    """
    import httpx

    from ingest.download import BASE_URL, USER_AGENT, file_name

    url = f"{BASE_URL}/{file_name(validate_month(month))}"
    try:
        resp = httpx.head(url, headers={"User-Agent": USER_AGENT}, follow_redirects=True)
        resp.raise_for_status()
        return int(resp.headers["content-length"])
    except (httpx.HTTPError, KeyError, ValueError):
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--month", required=True)
    parser.add_argument("--target", default="month-sliced")
    args = parser.parse_args()
    month = validate_month(args.month)
    logs = Path(os.environ.get("DATA_DIR", "data")) / "logs"

    oom_before = kernel_oom_lines()
    sampler = Sampler(logs / f"measure-{month}.tsv")
    sampler.start()
    started = time.monotonic()
    try:
        code = subprocess.run(["make", args.target, f"M={month}"], check=False).returncode
    finally:
        sampler.stop()
    seconds = time.monotonic() - started
    ooms = new_lines(oom_before, kernel_oom_lines())
    free = shutil.disk_usage(os.environ.get("DATA_DIR", ".")).free / 2**30

    s = summary(month, args.target, code, seconds, sampler, ooms, free, compressed_bytes(month))
    (logs / f"measure-{month}.json").write_text(json.dumps(s, indent=2))
    print("\n" + report(s))
    print(f"  samples: {logs / f'measure-{month}.tsv'}\n")
    recon = subprocess.run(["make", "recon-report", f"FROM={month}", f"TO={month}"], check=False)
    raise SystemExit(code or recon.returncode)


if __name__ == "__main__":
    main()
