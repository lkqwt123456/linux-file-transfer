#!/usr/bin/env python3
"""Portable regression checks for the black-box rejection helper."""
import errno
import socket
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import integration


class FakeSocket:
    def __init__(self, shutdown_error=None):
        self.shutdown_error = shutdown_error

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def shutdown(self, how):
        assert how == socket.SHUT_WR
        if self.shutdown_error is not None:
            raise self.shutdown_error


class RejectHelperTests(unittest.TestCase):
    def invoke(self, shutdown_error=None, response=integration.ERROR, receive_error=None):
        sock = FakeSocket(shutdown_error)
        server = SimpleNamespace(connect=lambda: sock)
        with patch.object(integration, 'send_bytes'), patch.object(
                integration, 'recv_frame', return_value=(response, b''),
                side_effect=receive_error) as receive:
            integration.reject(server, b'invalid request')
            receive.assert_called_once()

    def test_half_close_enotconn_still_reads_error(self):
        self.invoke(OSError(errno.ENOTCONN, 'already closed'))

    def test_half_close_enotconn_does_not_hide_success_response(self):
        with self.assertRaisesRegex(AssertionError, 'unexpectedly accepted'):
            self.invoke(OSError(errno.ENOTCONN, 'already closed'), integration.FINISH)

    def test_unrelated_shutdown_error_is_not_ignored(self):
        with self.assertRaises(OSError) as caught:
            self.invoke(OSError(errno.EINVAL, 'unrelated failure'))
        self.assertEqual(caught.exception.errno, errno.EINVAL)

    def test_timeout_is_never_accepted_as_rejection(self):
        with self.assertRaises(TimeoutError):
            self.invoke(receive_error=TimeoutError('no rejection response'))

    def test_prompt_eof_is_valid_rejection(self):
        sock = FakeSocket()
        server = SimpleNamespace(connect=lambda: sock)
        with patch.object(integration, 'send_bytes'), patch.object(
                integration, 'recv_frame', side_effect=EOFError):
            integration.reject(server, b'invalid request')


if __name__ == '__main__':
    unittest.main()
