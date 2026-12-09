#!/usr/bin/env python3
"""Bounded Linux resource sanity probe, not a rigorous benchmark.

  python3 tests/resource_probe.py --server build/server --client build/client
  python3 tests/resource_probe.py --server build/server --client build/client --size-mib 64

Uses only Python's standard library and the adjacent integration.py helpers.
Reports measured RSS/FD ranges, not throughput. Requires readable Linux /proc.
The server is always independent and owns only a new TemporaryDirectory root.
"""
import argparse
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import threading
import time

from integration import (LIST, Server, abandoned_upload, deadline, frame,
                         generate_file, no_temps, raw_download, raw_list,
                         remaining, require, run_client, send_bytes, sha_file)

MIB = 1024 * 1024
RSS_ALLOWANCE = 32 * MIB
FD_ALLOWANCE = 8


def proc_sample(pid):
    """Return RSS bytes and current fd count; fail rather than invent samples."""
    proc = Path("/proc") / str(pid)
    rss = None
    for line in (proc / "status").read_text(encoding="ascii").splitlines():
        if line.startswith("VmRSS:"):
            fields = line.split()
            require(len(fields) == 3 and fields[2] == "kB", "unexpected VmRSS format")
            rss = int(fields[1]) * 1024
            break
    require(rss is not None, "VmRSS unavailable in /proc/PID/status")
    count = len(list((proc / "fd").iterdir()))
    return rss, count


class Sampler:
    def __init__(self, server):
        self.server = server
        self.samples = []
        self.errors = []
        self.done = threading.Event()
        self.thread = threading.Thread(target=self._run, name="lft-proc-sampler", daemon=True)

    def _run(self):
        while not self.done.is_set():
            try:
                self.samples.append(proc_sample(self.server.process.pid))
            except (OSError, AssertionError) as error:
                self.errors.append(str(error))
                return
            self.done.wait(0.025)

    def start(self):
        self.thread.start()

    def stop(self):
        self.done.set()
        self.thread.join(timeout=2)
        require(not self.thread.is_alive(), "resource sampler did not terminate")
        require(not self.errors, "resource sampling failed: %r" % self.errors)
        require(bool(self.samples), "no /proc resource samples captured")


def settle_samples(server, count=8):
    values = []
    for _ in range(count):
        server.alive()
        values.append(proc_sample(server.process.pid))
        time.sleep(0.05)
    return values


def measured_upload(client, server, source, name, scratch, seconds):
    """File-backed output avoids PIPE deadlocks and unbounded captured output."""
    command = [str(Path(client).resolve()), "127.0.0.1", str(server.port),
               "upload", str(source), name]
    log_path = scratch / "upload-client.log"
    with open(log_path, "wb") as log:
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            result = process.wait(timeout=seconds)
            require(result == 0, "upload client failed: " +
                    log_path.read_text(encoding="utf-8", errors="replace")[-2000:])
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def connection_round(server, count, round_index):
    """Observe settled FDs after completed requests and abnormal disconnects."""
    end = deadline(45)
    for _ in range(count):
        remaining(end)
        raw_list(server)
    for _ in range(10):
        with server.connect(timeout=min(15, remaining(end))) as sock:
            send_bytes(sock, frame(LIST)[:5], end)
            # Closing here leaves only a partial protocol header at the server.
    for index in range(2):
        remaining(end)
        abandoned_upload(server, "probe-aborted-%d-%d.bin" % (round_index, index))
    no_temps(server)
    server.alive()
    return settle_samples(server)


def report_range(label, values, unit=1, suffix=""):
    print("%s: min=%.3f median=%.3f max=%.3f%s (n=%d)" %
          (label, min(values) / unit, statistics.median(values) / unit,
           max(values) / unit, suffix, len(values)))


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", required=True, help="trusted final Linux server executable")
    parser.add_argument("--client", required=True, help="trusted final client executable")
    parser.add_argument("--size-mib", type=int, default=64,
                        help="fixture size in MiB, 8..1024 (default: 64)")
    args = parser.parse_args()
    if not 8 <= args.size_mib <= 1024:
        parser.error("--size-mib must be between 8 and 1024")
    return args


def main():
    args = parse_args()
    require(sys.platform.startswith("linux") and Path("/proc/self/status").is_file(),
            "resource_probe requires Linux with readable /proc")
    size = args.size_mib * MIB
    # Explicit finite caps scale only with requested fixture size, never network progress.
    transfer_timeout = min(600, max(60, args.size_mib * 2))
    with tempfile.TemporaryDirectory(prefix="lft-resource-probe-") as directory:
        scratch = Path(directory)
        root = scratch / "server-root"
        root.mkdir()
        source = scratch / "large-source.bin"
        expected_hash = generate_file(source, size)
        server = Server(args.server, root, scratch)
        sampler = None
        try:
            server.start()
            for _ in range(6):
                raw_list(server)
            baseline = settle_samples(server)
            baseline_rss = int(statistics.median(rss for rss, _ in baseline))
            baseline_fd = int(statistics.median(fd for _, fd in baseline))
            sampler = Sampler(server)
            sampler.start()
            measured_upload(args.client, server, source, "large.bin", scratch, transfer_timeout)
            require(sha_file(root / "large.bin") == expected_hash, "large upload SHA256 mismatch")
            after_upload = settle_samples(server)
            total = raw_download(server, "large.bin", size, expected_hash,
                                 slow=True, seconds=transfer_timeout)
            require(total == size, "slow download byte count mismatch")
            target = scratch / "large-downloaded.bin"
            run_client(args.client, server, ["download", "large.bin", str(target)],
                       timeout=transfer_timeout)
            require(sha_file(target) == expected_hash, "client large download SHA256 mismatch")
            after_download = settle_samples(server)
            rounds = []
            for round_index in range(1, 4):
                rounds.append(connection_round(server, 40, round_index))
            no_temps(server)
            sampler.stop()
            samples = sampler.samples
            sampler = None
            server.alive()
            print("Fixture: %d MiB; SHA256=%s" % (args.size_mib, expected_hash))
            print("Verified upload, delayed-reader raw DATA + FINISH byte count/hash, and CLI download.")
            print("Sampling: Linux /proc/%d/status VmRSS and /proc/%d/fd" %
                  (server.process.pid, server.process.pid))
            report_range("Baseline VmRSS", [rss for rss, _ in baseline], MIB, " MiB")
            report_range("Observed VmRSS", [rss for rss, _ in samples], MIB, " MiB")
            report_range("After upload VmRSS", [rss for rss, _ in after_upload], MIB, " MiB")
            report_range("After download VmRSS", [rss for rss, _ in after_download], MIB, " MiB")
            report_range("Baseline FDs", [fd for _, fd in baseline])
            report_range("Observed FDs (active connections included)", [fd for _, fd in samples])
            print("Connection rounds: 3; each has 40 completed LISTs + 12 aborted connections")
            print("(10 partial-header closes + 2 mid-upload closes); temporary cleanup precedes settled samples.")
            for index, values in enumerate(rounds, 1):
                report_range("FDs after %d completed + %d aborted connections" %
                             (40 * index, 12 * index), [fd for _, fd in values])
            peak_growth = max(rss for rss, _ in samples) - baseline_rss
            fd_end = max(fd for _, fd in rounds[-1])
            print("Measured peak RSS - median baseline: %.3f MiB; allowed <32 MiB" %
                  (peak_growth / MIB))
            print("Settled final FD maximum - baseline median: %d; allowed <=%d" %
                  (fd_end - baseline_fd, FD_ALLOWANCE))
            print("Not a rigorous benchmark: RSS includes allocator/thread-stack/page residency effects;")
            print("25 ms sampling may miss peaks. A single-size run cannot prove asymptotic scaling.")
            print("The <32 MiB sanity bound tolerates fixed overhead; compare 8/64/128 MiB runs")
            print("to investigate growth. Small fixtures alone cannot establish bounded-memory streaming.")
            require(peak_growth < RSS_ALLOWANCE,
                    "RSS increase exceeded 32 MiB streaming sanity bound (not a formal leak proof)")
            require(fd_end <= baseline_fd + FD_ALLOWANCE,
                    "settled descriptor count increased beyond tolerance after repeated connections")
            print("PASS resource sanity checks (no throughput claim)")
        finally:
            try:
                if sampler is not None:
                    sampler.stop()
            finally:
                server.stop()
                server.report_send_stats()
                if server.stderr:
                    print("--- server stderr (last 4000 characters) ---\n" + server.stderr[-4000:])


if __name__ == "__main__":
    main()
