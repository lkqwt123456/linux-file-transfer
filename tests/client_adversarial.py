#!/usr/bin/env python3
"""Check an explicitly supplied trusted client against local fake LFT/1 servers.

Usage: python3 tests/client_adversarial.py --client build/client
Only the Python standard library is required. No builds or downloads are performed.
"""

import argparse
import errno
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import threading

MAGIC = 0x4C465431
HEADER = struct.Struct("!IHHI")
UPLOAD, READY, DOWNLOAD, INFO, DATA, LIST, ENTRY, FINISH, ERROR = range(1, 10)
TIMEOUT = 10


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def frame(kind, body=b""):
    return HEADER.pack(MAGIC, 1, kind, len(body)) + body


def info(size):
    return frame(INFO, struct.pack("!Q", size))


def recv_exact(connection, count):
    result = bytearray()
    while len(result) < count:
        piece = connection.recv(count - len(result))
        if not piece:
            raise EOFError("client closed before complete request")
        result.extend(piece)
    return bytes(result)


def recv_frame(connection):
    magic, version, kind, size = HEADER.unpack(recv_exact(connection, HEADER.size))
    require((magic, version) == (MAGIC, 1), "invalid client frame header")
    require(size <= 65536, "oversized client frame")
    return kind, recv_exact(connection, size)


def run_fake(client, arguments, response, expected_request, success, upload=False):
    """Send each adversarial response in one write, keeping its frames coalesced."""
    errors = []
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(TIMEOUT)
        port = listener.getsockname()[1]

        def serve():
            try:
                with listener.accept()[0] as connection:
                    connection.settimeout(TIMEOUT)
                    kind, body = recv_frame(connection)
                    require(kind == expected_request, "unexpected client request type")
                    if upload:
                        require(len(body) >= 11 and struct.unpack("!Q", body[:8])[0] == 0,
                                "test upload source must be empty")
                        connection.sendall(frame(READY))
                        require(recv_frame(connection) == (FINISH, b""),
                                "empty upload must send FINISH after READY")
                    # All frames fit in one small loopback write: the final frame's
                    # following bytes must not be mistaken for a successful end.
                    connection.sendall(response)
                    connection.shutdown(socket.SHUT_WR)
            except OSError as error:
                # A correctly rejecting client may close/reset before shutdown.
                if success or error.errno not in (errno.EPIPE, errno.ECONNRESET, errno.ENOTCONN):
                    errors.append(error)
            except Exception as error:
                errors.append(error)

        worker = threading.Thread(target=serve, daemon=True)
        worker.start()
        try:
            result = subprocess.run(
                [str(client), "127.0.0.1", str(port)] + list(arguments),
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                timeout=TIMEOUT,
            )
        finally:
            worker.join(TIMEOUT + 1)
        require(not worker.is_alive(), "fake server thread did not finish")
        require(not errors, "fake server failed: %r" % errors)
        require((result.returncode == 0) == success,
                "unexpected client exit %d for %r: %s" % (
                    result.returncode, arguments,
                    result.stderr.decode("utf-8", "replace")[-1500:]))
        return result


def download_cases(client, scratch):
    cases = [
        ("empty-ok", info(0) + frame(FINISH), True),
        ("finish-extra", info(0) + frame(FINISH) + frame(DATA, b"x"), False),
        ("finish-partial-extra", info(0) + frame(FINISH) + b"L", False),
        ("early-finish", info(3) + frame(DATA, b"x") + frame(FINISH), False),
        ("excess-data", info(1) + frame(DATA, b"xx") + frame(FINISH), False),
        ("missing-finish", info(1) + frame(DATA, b"x"), False),
        ("invalid-initial-state", frame(READY), False),
        ("invalid-data-state", info(1) + frame(READY), False),
        ("partial-header", info(1) + frame(DATA, b"x")[:7], False),
        ("partial-body", info(3) + frame(DATA, b"abc")[:-1], False),
        ("server-error", frame(ERROR, struct.pack("!HH", 3, 7) + b"missing"), False),
    ]
    for label, response, success in cases:
        # A separate parent directory makes final-file and temporary-file assertions
        # independent of earlier successful cases.
        destination = scratch / label
        destination.mkdir()
        target = destination / "result.bin"
        run_fake(client, ["download", "remote.bin", str(target)], response,
                 DOWNLOAD, success)
        require(not list(destination.glob(".lft-*")), label + " leaked a temporary file")
        if success:
            require(target.is_file() and target.read_bytes() == b"", "empty success was not published")
        else:
            require(not target.exists(), label + " published an invalid download")
            require(not list(destination.iterdir()), label + " left destination artifacts")
        print("PASS download", label)


def final_response_cases(client, scratch):
    for label, response, success in (
        ("empty-ok", frame(FINISH), True),
        ("finish-extra", frame(FINISH) + frame(DATA, b"x"), False),
        ("invalid-state", frame(READY), False),
    ):
        run_fake(client, ["list"], response, LIST, success)
        print("PASS list", label)

    source = scratch / "empty-source.bin"
    source.write_bytes(b"")
    for label, response, success in (
        ("empty-ok", frame(FINISH), True),
        ("finish-extra", frame(FINISH) + frame(DATA, b"x"), False),
        ("invalid-state", frame(READY), False),
    ):
        run_fake(client, ["upload", str(source), "remote.bin"], response,
                 UPLOAD, success, upload=True)
        print("PASS upload", label)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client", required=True, help="trusted client executable to test")
    arguments = parser.parse_args()
    client = Path(arguments.client).resolve()
    require(client.is_file(), "client executable does not exist")
    with tempfile.TemporaryDirectory(prefix="lft-client-adversarial-") as directory:
        scratch = Path(directory)
        download_cases(client, scratch)
        final_response_cases(client, scratch)
    print("PASS all client adversarial cases")


if __name__ == "__main__":
    main()
