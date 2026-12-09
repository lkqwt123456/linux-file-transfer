#!/usr/bin/env python3
"""Black-box LFT/1 checks (Python 3 standard library only).

  python3 tests/integration.py --server build/server --client build/client
  python3 tests/integration.py --server build/server --client build/client --inline-server
  python3 tests/integration.py --server build/blocking_server --client build/client --blocking
  python3 tests/integration.py --server build/blocking_server --client build/client --blocking --upload-only

Each run owns one TemporaryDirectory, an independent server, and a loopback port.
No build or executable discovery is performed. Only run trusted supplied executables.
"""
import argparse
import concurrent.futures
import errno
import hashlib
import os
from pathlib import Path
import re
import signal
import socket
import struct
import subprocess
import tempfile
import time

MAGIC = 0x4C465431
HEADER = struct.Struct("!IHHI")
BLOCK = 65536
UPLOAD, READY, DOWNLOAD, INFO, DATA, LIST, ENTRY, FINISH, ERROR = range(1, 10)
IO_TIMEOUT = 15.0


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def frame(kind, body=b""):
    return HEADER.pack(MAGIC, 1, kind, len(body)) + body


def named(name):
    value = name.encode("utf-8") if isinstance(name, str) else name
    return struct.pack("!H", len(value)) + value


def upload_request(name, size):
    return frame(UPLOAD, struct.pack("!Q", size) + named(name))


def deadline(seconds=IO_TIMEOUT):
    return time.monotonic() + seconds


def remaining(end):
    value = end - time.monotonic()
    if value <= 0:
        raise TimeoutError("transaction deadline exceeded")
    return value


def send_bytes(sock, data, end, fragments=None):
    """Fragments deliberately split headers, bodies, and adjacent frames."""
    if fragments is None:
        sock.settimeout(remaining(end))
        sock.sendall(data)
        return
    offset = 0
    for length in fragments:
        if offset >= len(data):
            break
        sock.settimeout(remaining(end))
        sock.sendall(data[offset:offset + length])
        offset += length
    if offset < len(data):
        sock.settimeout(remaining(end))
        sock.sendall(data[offset:])


def recv_exact(sock, size, end, delay=0.0, chunk_limit=65536):
    chunks = []
    while size:
        sock.settimeout(remaining(end))
        part = sock.recv(min(size, chunk_limit))
        if not part:
            raise EOFError("connection closed with %d bytes missing" % size)
        chunks.append(part)
        size -= len(part)
        if delay:
            time.sleep(min(delay, remaining(end)))
    return b"".join(chunks)


def recv_frame(sock, end, delay=0.0, chunk_limit=65536):
    magic, version, kind, size = HEADER.unpack(recv_exact(sock, HEADER.size, end))
    require(magic == MAGIC and version == 1, "invalid response header")
    require(1 <= kind <= 9 and size <= BLOCK, "invalid response type/body length")
    body = recv_exact(sock, size, end, delay, chunk_limit)
    if kind in (READY, LIST, FINISH):
        require(not body, "nonempty control frame")
    if kind == DATA:
        require(bool(body), "empty DATA")
    if kind == ERROR:
        require(len(body) >= 4, "short ERROR")
        code, length = struct.unpack("!HH", body[:4])
        require(1 <= code <= 9 and length <= 1024 and len(body) == 4 + length,
                "invalid ERROR body")
        require(b"\0" not in body[4:], "NUL in ERROR text")
        body[4:].decode("utf-8")
    return kind, body


def expect(sock, kind, end):
    actual, body = recv_frame(sock, end)
    require(actual == kind, "expected type %d, got %d (%r)" % (kind, actual, body[:100]))
    return body


def sha_file(path):
    result = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(BLOCK), b""):
            result.update(block)
    return result.hexdigest()


def generate_file(path, size):
    """Bounded-memory deterministic binary fixture, including NUL bytes."""
    block = bytes(range(256)) * 256
    result = hashlib.sha256()
    with open(path, "wb") as target:
        while size:
            piece = block[:min(size, len(block))]
            target.write(piece)
            result.update(piece)
            size -= len(piece)
    return result.hexdigest()


class Server:
    def __init__(self, executable, root, scratch, blocking=False, upload_only=False,
                 inline_server=False):
        require(not (blocking and inline_server), "--inline-server is only valid for the final server")
        self.inline_server = inline_server
        self.executable = str(Path(executable).resolve())
        self.root = Path(root)
        self.scratch = Path(scratch)
        self.blocking = blocking
        self.upload_only = upload_only
        self.process = None
        self.stderr = ""
        self.log_path = self.scratch / "server.stderr"
        self.log = None
        with socket.socket() as reserved:
            reserved.settimeout(IO_TIMEOUT)
            reserved.bind(("127.0.0.1", 0))
            self.port = reserved.getsockname()[1]

    def start(self):
        args = [self.executable, "--port", str(self.port), "--root", str(self.root)]
        if self.blocking:
            if self.upload_only:
                args += ["--operation", "upload"]
        else:
            args += ["--threads", "4", "--queue-capacity", "64",
                     "--max-connections", "128", "--socket-send-buffer", "4096"]
            if self.inline_server:
                args.append("--inline")
        self.log = open(self.log_path, "wb")
        self.process = subprocess.Popen(args, stdin=subprocess.DEVNULL,
                                        stdout=subprocess.DEVNULL, stderr=self.log)
        end = deadline(8)
        while time.monotonic() < end:
            if self.process.poll() is not None:
                self.stop()
                raise AssertionError("server exited during startup: " + self.stderr[-3000:])
            try:
                with self.connect(timeout=0.2):
                    return self
            except (OSError, TimeoutError):
                time.sleep(0.03)
        raise TimeoutError("server did not listen within eight seconds")

    def connect(self, timeout=IO_TIMEOUT):
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=timeout)
        sock.settimeout(timeout)
        return sock

    def alive(self):
        require(self.process is not None and self.process.poll() is None,
                "server is no longer running")

    def stop(self, graceful=False):
        forced = False
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=6)
            except subprocess.TimeoutExpired:
                forced = True
                self.process.kill()
                self.process.wait(timeout=5)
        if self.log is not None:
            self.log.close()
            self.log = None
        if self.log_path.exists():
            self.stderr = self.log_path.read_text(encoding="utf-8", errors="replace")
        if graceful:
            require(not forced, "SIGTERM did not stop server within six seconds")
        return self.stderr

    def report_send_stats(self):
        counts = {}
        for key in ("send_eagain", "short_sends"):
            matches = re.findall(r"\b" + key + r"\s*[=:]\s*(\d+)", self.stderr)
            counts[key] = int(matches[-1]) if matches else None
        print("send statistics:", counts)
        if any(value is None for value in counts.values()):
            print("COVERAGE UNCONFIRMED: server stderr lacks send_eagain/short_sends statistics")
        elif not all(value > 0 for value in counts.values()):
            print("COVERAGE UNCONFIRMED: real slow transfer did not demonstrate both send paths")
        else:
            print("COVERAGE CONFIRMED: measured nonzero EAGAIN and short sends")


def run_client(client, server, arguments, success=True, timeout=25):
    command = [str(Path(client).resolve()), "127.0.0.1", str(server.port)] + list(arguments)
    result = subprocess.run(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=timeout)
    require((result.returncode == 0) == success,
            "client exit %d for %r: %s" % (result.returncode, arguments,
              result.stderr.decode("utf-8", "replace")[-1500:]))
    return result


def raw_upload(server, name, content, split=False, half_close=False):
    end = deadline()
    with server.connect() as sock:
        send_bytes(sock, upload_request(name, len(content)), end,
                   [1, 2, 1, 3, 4, 1, 2, 1] if split else None)
        expect(sock, READY, end)
        wire = b"".join(frame(DATA, content[i:i + BLOCK])
                        for i in range(0, len(content), BLOCK)) + frame(FINISH)
        send_bytes(sock, wire, end, [1, 11, 2, 17, 65530, 8, 1] if split else None)
        if half_close:
            sock.shutdown(socket.SHUT_WR)
        expect(sock, FINISH, end)


def raw_download(server, name, expected_size, expected_hash, slow=False, seconds=30):
    end = deadline(seconds)
    with server.connect() as sock:
        send_bytes(sock, frame(DOWNLOAD, named(name)), end, [1, 3, 5, 2, 1])
        sock.shutdown(socket.SHUT_WR)
        if slow:
            # Give the 4096-byte server send buffer time to apply real backpressure.
            time.sleep(0.4)
        info = expect(sock, INFO, end)
        require(len(info) == 8 and struct.unpack("!Q", info)[0] == expected_size,
                "FILE_INFO size mismatch")
        digest, total = hashlib.sha256(), 0
        while True:
            kind, body = recv_frame(sock, end, 0.001 if slow else 0.0,
                                    16384 if slow else BLOCK)
            if kind == FINISH:
                break
            require(kind == DATA, "download did not return DATA/FINISH")
            total += len(body)
            require(total <= expected_size, "download exceeded advertised size")
            digest.update(body)
        require(total == expected_size and digest.hexdigest() == expected_hash,
                "download byte count/SHA256 mismatch")
        return total


def raw_list(server, half_close=True):
    end = deadline()
    entries = {}
    with server.connect() as sock:
        send_bytes(sock, frame(LIST), end, [1] * HEADER.size)
        if half_close:
            sock.shutdown(socket.SHUT_WR)
        while True:
            kind, body = recv_frame(sock, end)
            if kind == FINISH:
                return entries
            require(kind == ENTRY and len(body) >= 10, "invalid LIST_ENTRY")
            size, length = struct.unpack("!QH", body[:10])
            require(1 <= length <= 255 and len(body) == length + 10,
                    "LIST_ENTRY length mismatch")
            name = body[10:].decode("utf-8")
            require(name not in entries, "duplicate LIST_ENTRY")
            entries[name] = size


def reject(server, payload, upload_size=None, close_write=True):
    """An ERROR or prompt EOF/reset is valid; a timeout is always a failure."""
    end = deadline(5)
    with server.connect() as sock:
        if upload_size is not None:
            name, size = upload_size
            send_bytes(sock, upload_request(name, size), end)
            expect(sock, READY, end)
        try:
            send_bytes(sock, payload, end)
            if close_write:
                try:
                    sock.shutdown(socket.SHUT_WR)
                except OSError as error:
                    # A fast reject can close before our half-close. Still read
                    # any buffered response: FINISH must not become a false PASS.
                    if error.errno != errno.ENOTCONN:
                        raise
            kind, _ = recv_frame(sock, end)
        except (EOFError, ConnectionResetError, BrokenPipeError):
            return
        require(kind == ERROR, "invalid input unexpectedly accepted (type %d)" % kind)


def no_temps(server, timeout=4):
    end = deadline(timeout)
    while True:
        leftovers = list(server.root.glob(".lft-*"))
        if not leftovers:
            return
        require(time.monotonic() < end, "temporary uploads leaked: %r" % leftovers)
        time.sleep(0.04)


def abandoned_upload(server, name="abandoned.bin"):
    end = deadline()
    with server.connect() as sock:
        send_bytes(sock, upload_request(name, BLOCK * 4), end)
        expect(sock, READY, end)
        send_bytes(sock, frame(DATA, b"a" * BLOCK) + frame(DATA, b"b" * BLOCK)[:39], end)
    no_temps(server)
    require(not (server.root / name).exists(), "aborted upload was published")


def basic_cases(server, client, scratch, upload_only):
    fixtures = [("empty.bin", b""), ("text.txt", b"hello LFT\n"),
                ("random.bin", os.urandom(BLOCK * 3 + 113)),
                ("中文 空格.txt", "带空格的 UTF-8 文件\n".encode("utf-8"))]
    for index, (name, content) in enumerate(fixtures):
        source = scratch / ("source-%d" % index)
        source.write_bytes(content)
        # Exercise both default LOCAL_PATH basename and explicit REMOTE_NAME.
        if index == 1:
            source = scratch / name
            source.write_bytes(content)
            arguments = ["upload", str(source)]
        else:
            arguments = ["upload", str(source), name]
        run_client(client, server, arguments)
        require(sha_file(server.root / name) == hashlib.sha256(content).hexdigest(),
                "uploaded SHA256 mismatch: " + name)
        if not upload_only:
            target = scratch / ("download-%d" % index)
            run_client(client, server, ["download", name, str(target)])
            require(sha_file(target) == sha_file(source), "client download SHA256 mismatch")
            raw_download(server, name, len(content), hashlib.sha256(content).hexdigest())
    run_client(client, server, ["upload", str(scratch / "source-0"), "empty.bin"], success=False)
    if not upload_only:
        listing = run_client(client, server, ["list"])
        for name, _ in fixtures:
            require(name.encode("utf-8") in listing.stdout, "client list omitted " + name)
        entries = raw_list(server)
        for name, content in fixtures:
            require(entries.get(name) == len(content), "list size/name mismatch")
        run_client(client, server, ["download", "missing.bin", str(scratch / "missing")], success=False)
        require(not (scratch / "missing").exists(), "missing download created final file")
        reject(server, frame(DOWNLOAD, named("missing.bin")))
    for index, split in enumerate((False, True)):
        data = os.urandom(BLOCK * 2 + 29)
        name = "raw-%d.bin" % index
        raw_upload(server, name, data, split=split, half_close=True)
        require(sha_file(server.root / name) == hashlib.sha256(data).hexdigest(),
                "segmented/coalesced upload SHA256 mismatch")
    print("PASS basic CLI, SHA256, empty/text/random/Unicode, segmented/coalesced frames, half-close")


def malformed_cases(server, upload_only):
    bad_names = [b"", b".", b"..", b"../escape", b"a/b", b"a\\b", b"bad\0name",
                 b"\xff", b"a" * 256, b".lft-internal"]
    for name in bad_names:
        reject(server, upload_request(name, 0))
        if not upload_only:
            reject(server, frame(DOWNLOAD, named(name)))
    for wire in (frame(DATA, b"x"), frame(FINISH), frame(READY), frame(INFO, b"\0" * 8),
                 frame(ENTRY, struct.pack("!Q", 0) + named("x")), frame(ERROR, b"\0\1\0\0"),
                 HEADER.pack(0, 1, LIST, 0), HEADER.pack(MAGIC, 2, LIST, 0),
                 HEADER.pack(MAGIC, 1, 999, 0), HEADER.pack(MAGIC, 1, DATA, BLOCK + 1),
                 frame(DATA), frame(UPLOAD, b"\0"), frame(LIST, b"x"),
                 frame(UPLOAD, struct.pack("!Q", 0) + named("x") + b"tail")):
        reject(server, wire)
    for index, partial in enumerate((b"L", frame(UPLOAD, b"\0" * 20)[:8],
                                     upload_request("truncated.bin", 10)[:-1])):
        reject(server, partial)
    scenarios = [("early-finish", 5, frame(FINISH)),
                 ("excess-data", 1, frame(DATA, b"ab") + frame(FINISH)),
                 ("duplicate-request", 1, upload_request("other.bin", 0)),
                 ("empty-data", 0, frame(DATA)),
                 ("partial-data", 50, frame(DATA, b"x" * 50)[:-3]),
                 ("missing-finish", 1, frame(DATA, b"x")),
                 ("finish-extra", 0, frame(FINISH) + frame(DATA, b"x"))]
    for label, size, wire in scenarios:
        reject(server, wire, (label + ".bin", size))
        require(not (server.root / (label + ".bin")).exists(), label + " published a file")
    abandoned_upload(server)
    no_temps(server)
    server.alive()
    print("PASS invalid names/states/headers, premature FINISH, excess DATA, partial EOF, abort cleanup")


def special_files(server, scratch, upload_only):
    outside = scratch / "outside-secret"
    outside.write_bytes(b"outside-root-must-not-change")
    symlink = server.root / "link.bin"
    fifo = server.root / "pipe.bin"
    if hasattr(os, "symlink"):
        try:
            os.symlink(outside, symlink)
        except (OSError, NotImplementedError) as error:
            print("SKIP symlink creation:", error)
        else:
            reject(server, upload_request("link.bin", 0))
            if not upload_only:
                reject(server, frame(DOWNLOAD, named("link.bin")))
            require(outside.read_bytes() == b"outside-root-must-not-change", "symlink target changed")
    if hasattr(os, "mkfifo"):
        os.mkfifo(fifo)
        reject(server, upload_request("pipe.bin", 0))
        if not upload_only:
            reject(server, frame(DOWNLOAD, named("pipe.bin")))
    else:
        print("SKIP FIFO: os.mkfifo unavailable (run on Linux for coverage)")
    (server.root / "directory").mkdir()
    reject(server, upload_request("directory", 0))
    if not upload_only:
        reject(server, frame(DOWNLOAD, named("directory")))
        entries = raw_list(server)
        require(not {"link.bin", "pipe.bin", "directory"}.intersection(entries),
                "listing exposed nonregular entry")
    server.alive()
    print("PASS existing symlink/FIFO/directory refusal (subject to platform skips)")


def concurrency_cases(server, client, scratch):
    import threading
    def different(index):
        path = scratch / ("parallel-source-%d" % index)
        path.write_bytes(os.urandom(BLOCK + index))
        name = "parallel-%d.bin" % index
        run_client(client, server, ["upload", str(path), name])
        require(sha_file(path) == sha_file(server.root / name), "parallel upload hash mismatch")
        if not server.upload_only:
            target = scratch / ("parallel-download-%d" % index)
            run_client(client, server, ["download", name, str(target)])
            require(sha_file(target) == sha_file(path), "parallel download hash mismatch")
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(different, range(12)))
    if not server.upload_only:
        shared_hash = sha_file(scratch / "parallel-source-0")
        download_barrier = threading.Barrier(8, timeout=8)
        def shared_download(index):
            target = scratch / ("shared-download-%d" % index)
            download_barrier.wait()
            run_client(client, server, ["download", "parallel-0.bin", str(target)])
            require(sha_file(target) == shared_hash, "concurrent same-file download hash mismatch")
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(shared_download, range(8)))
    # Both contenders begin before either can commit. Servers may reject at request
    # time or at no-replace commit; either policy must produce exactly one winner.
    content = [os.urandom(BLOCK * 2 + 17), os.urandom(BLOCK * 2 + 31)]
    barrier = threading.Barrier(2, timeout=8)
    def contender(index):
        barrier.wait()
        end = deadline()
        with server.connect() as sock:
            send_bytes(sock, upload_request("race.bin", len(content[index])), end)
            kind, _ = recv_frame(sock, end)
            if kind == ERROR:
                return False
            require(kind == READY, "race upload did not get READY/ERROR")
            send_bytes(sock, b"".join(frame(DATA, content[index][i:i + BLOCK])
                       for i in range(0, len(content[index]), BLOCK)) + frame(FINISH), end)
            kind, _ = recv_frame(sock, end)
            require(kind in (FINISH, ERROR), "unexpected race response")
            return kind == FINISH
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        winners = list(pool.map(contender, range(2)))
    require(sum(winners) == 1, "same-name conflict must have exactly one winner: %r" % winners)
    winner = winners.index(True)
    require(sha_file(server.root / "race.bin") == hashlib.sha256(content[winner]).hexdigest(),
            "same-name race winner content corrupted")
    def short_connection(_):
        try:
            with server.connect(timeout=2) as sock:
                sock.settimeout(2)
                sock.sendall(upload_request("stress-incomplete.bin", 0)[:5])
        except OSError:
            pass  # Admission refusal is allowed under stress.
    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
        list(pool.map(short_connection, range(160)))
    raw_upload(server, "after-stress.bin", b"still alive")
    no_temps(server)
    server.alive()
    if server.upload_only:
        print("PASS concurrent distinct uploads, exactly-one same-name winner, short-connection pressure")
    else:
        print("PASS mixed concurrent uploads/downloads, simultaneous same-file downloads + SHA256,")
        print("exactly-one same-name upload winner, short-connection pressure")


def download_disconnect_and_slow(server):
    name = "slow-large.bin"
    size = 8 * 1024 * 1024
    digest = generate_file(server.root / name, size)
    with server.connect() as sock:
        end = deadline()
        send_bytes(sock, frame(DOWNLOAD, named(name)), end)
        expect(sock, INFO, end)
        # Abort after the server has begun a real download; Linux SO_LINGER(0)
        # produces RST instead of orderly FIN, exercising SIGPIPE/error handling.
        expect(sock, DATA, end)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    raw_upload(server, "after-download-rst.bin", b"alive after RST")
    total = raw_download(server, name, size, digest, slow=True, seconds=60)
    require(total == size, "slow download incomplete")
    server.alive()
    print("PASS mid-download RST + liveness, 8 MiB delayed-reader DATA/FINISH count + SHA256")


def active_sigterm(server, upload_only):
    end = deadline()
    upload = server.connect()
    download = None
    try:
        send_bytes(upload, upload_request("term-incomplete.bin", 16 * 1024 * 1024), end)
        expect(upload, READY, end)
        send_bytes(upload, frame(DATA, b"x" * BLOCK), end)
        if not upload_only and not server.blocking:
            generate_file(server.root / "term-source.bin", 8 * 1024 * 1024)
            download = server.connect()
            send_bytes(download, frame(DOWNLOAD, named("term-source.bin")), end)
            expect(download, INFO, end)
        server.stop(graceful=True)
    finally:
        upload.close()
        if download is not None:
            download.close()
    require(not (server.root / "term-incomplete.bin").exists(), "SIGTERM published incomplete upload")
    no_temps(server)
    print("PASS SIGTERM during active transfer: bounded exit and upload temporary cleanup")


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", required=True, help="trusted server executable")
    parser.add_argument("--client", required=True, help="trusted client executable")
    parser.add_argument("--blocking", action="store_true", help="teaching single-thread server CLI")
    parser.add_argument("--upload-only", action="store_true", help="only upload operations (stage 2)")
    parser.add_argument("--inline-server", action="store_true",
                        help="final server only: pass --inline for single-thread epoll execution")
    args = parser.parse_args()
    if args.blocking and args.inline_server:
        parser.error("--inline-server cannot be combined with --blocking")
    return args


def main():
    args = parse_args()
    with tempfile.TemporaryDirectory(prefix="lft-integration-") as directory:
        scratch = Path(directory)
        root = scratch / "server-root"
        root.mkdir()
        server = Server(args.server, root, scratch, args.blocking, args.upload_only,
                        inline_server=args.inline_server)
        try:
            server.start()
            basic_cases(server, args.client, scratch, args.upload_only)
            malformed_cases(server, args.upload_only)
            special_files(server, scratch, args.upload_only)
            if not args.blocking:
                concurrency_cases(server, args.client, scratch)
            if not args.upload_only:
                download_disconnect_and_slow(server)
            if args.blocking:
                print("SKIP active-transfer SIGTERM: teaching blocking server is an intermediate stage;")
                print("it may wait for blocking I/O. Active shutdown/cleanup is required only of final epoll server.")
            elif os.name == "posix":
                active_sigterm(server, args.upload_only)
            else:
                print("SKIP POSIX SIGTERM cleanup verification on non-POSIX host")
            print("PASS all requested integration cases")
        finally:
            server.stop()
            if not args.blocking and not args.upload_only:
                server.report_send_stats()
            if server.stderr:
                print("--- server stderr (last 4000 characters) ---\n" + server.stderr[-4000:])


if __name__ == "__main__":
    main()
