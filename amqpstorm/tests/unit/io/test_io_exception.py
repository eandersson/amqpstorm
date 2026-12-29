import select
import socket
from errno import EAGAIN
from errno import EINTR
from errno import EWOULDBLOCK

import unittest
from unittest import mock

from amqpstorm import AMQPConnectionError
from amqpstorm import compatibility
from amqpstorm.io import IO
from amqpstorm.io import Poller
from amqpstorm.io import SelectPoller
from amqpstorm.tests.utility import FakeConnection
from amqpstorm.tests.utility import TestFramework


class IOExceptionTests(TestFramework):
    def test_io_shutdown_with_io_error(self):
        connection = FakeConnection()

        io = IO(connection.parameters)
        io._exceptions = []
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.shutdown.side_effect = OSError()
        io._close_socket()

    def test_io_close_socket_nullified_mid_call(self):
        connection = FakeConnection()

        io = IO(connection.parameters)
        io._exceptions = []
        sock = mock.Mock(name='socket', spec=socket.socket)

        def clear_socket(*_):
            io.socket = None

        sock.shutdown.side_effect = clear_socket
        io.socket = sock

        io._close_socket()

        sock.close.assert_called_once()

    def test_io_receive_raises_socket_error(self):
        connection = FakeConnection()

        io = IO(connection.parameters, exceptions=connection.exceptions)
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.recv.side_effect = socket.error('travis-ci')
        io._receive()
        self.assertRaisesRegex(
            AMQPConnectionError,
            'travis-ci',
            connection.check_for_errors
        )

    def test_io_receive_raises_ssl_want_read_error(self):
        connection = FakeConnection()

        io = IO(connection.parameters, exceptions=connection.exceptions)
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.recv.side_effect = compatibility.SSLWantReadError()
        io._receive()
        self.assertIsNone(connection.check_for_errors())

    def test_io_receive_does_not_raise_on_block(self):
        connection = FakeConnection()

        io = IO(connection.parameters, exceptions=connection.exceptions)
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.recv.side_effect = OSError(EWOULDBLOCK, 'would block')
        io._receive()
        self.assertIsNone(connection.check_for_errors())

    def test_io_receive_raises_socket_timeout(self):
        connection = FakeConnection()
        io = IO(connection.parameters)
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.recv.side_effect = socket.timeout('timeout')
        io._receive()
        self.assertIsNone(connection.check_for_errors())

    def test_io_simple_send_with_error(self):
        connection = FakeConnection()

        io = IO(connection.parameters)
        io._exceptions = []
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.send.side_effect = socket.error('error')
        io.write_to_socket(self.message.encode('utf-8'))

        self.assertIsInstance(io._exceptions[0], AMQPConnectionError)

    def test_io_simple_send_with_recoverable_error(self):
        connection = FakeConnection()
        self.raised = False

        def custom_raise(*_):
            if self.raised:
                return 1
            self.raised = True
            raise OSError(EWOULDBLOCK, 'would block')

        io = IO(connection.parameters)
        io._exceptions = []
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.send.side_effect = custom_raise
        io.write_to_socket(self.message.encode('utf-8'))

        self.assertTrue(self.raised)
        self.assertFalse(io._exceptions)

    def test_io_simple_send_with_timeout_error(self):
        connection = FakeConnection()
        self.raised = False

        def custom_raise(*_):
            if self.raised:
                return 1
            self.raised = True
            raise socket.timeout()

        io = IO(connection.parameters)
        io._exceptions = []
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.send.side_effect = custom_raise
        io.write_to_socket(self.message.encode('utf-8'))

        self.assertTrue(self.raised)
        self.assertFalse(io._exceptions)

    def test_io_send_gives_up_when_connection_is_dead(self):
        connection = FakeConnection()
        for error in (socket.timeout(), BlockingIOError(EAGAIN, 'again')):
            io = IO(connection.parameters)
            calls = []

            def on_send(_):
                calls.append(1)
                if len(calls) == 3:
                    # E.g. reported by the heartbeat checker.
                    io._exceptions.append(AMQPConnectionError('dead'))
                if len(calls) > 3:
                    return 1
                raise error

            io.socket = mock.Mock(name='socket', spec=socket.socket)
            io.socket.send.side_effect = on_send
            io.write_to_socket(self.message.encode('utf-8'))

            self.assertEqual(len(calls), 3)
            self.assertEqual(len(io._exceptions), 1)

    def test_io_simple_send_with_io_error(self):
        connection = FakeConnection()

        io = IO(connection.parameters)
        io._exceptions = []
        io.socket = None
        io.write_to_socket(self.message.encode('utf-8'))

        self.assertTrue(io._exceptions)

    def test_io_ssl_connection_without_ssl_library(self):
        compatibility.SSL_SUPPORTED = False
        try:
            parameters = FakeConnection().parameters
            parameters['ssl'] = True
            io = IO(parameters)
            self.assertRaisesRegex(
                AMQPConnectionError,
                'Python not compiled with support for TLSv1 or higher',
                io.open
            )
        finally:
            compatibility.SSL_SUPPORTED = True

    @mock.patch('amqpstorm.compatibility.SSL_SUPPORTED',
                return_value=False)
    def test_io_normal_connection_without_ssl_library(self, _):
        connection = FakeConnection()
        connection.parameters['hostname'] = 'localhost'
        connection.parameters['port'] = 12345
        parameters = connection.parameters
        io = IO(parameters)
        self.assertRaisesRegex(
            AMQPConnectionError,
            'Could not connect to localhost:12345 error:',
            io.open
        )

    @mock.patch('socket.getaddrinfo',
                side_effect=socket.gaierror('could not connect'))
    def test_io_raises_gaierror(self, _):
        connection = FakeConnection()
        connection.parameters['hostname'] = 'localhost'
        connection.parameters['port'] = 1234
        parameters = connection.parameters
        io = IO(parameters)
        self.assertRaisesRegex(
            AMQPConnectionError,
            'could not connect',
            io._get_socket_addresses
        )

    @mock.patch('select.select')
    def test_io_poller_raises(self, mock_select):
        mock_select.side_effect = select.error('travis-ci')
        exceptions = []
        poller = SelectPoller(0, exceptions)
        self.assertFalse(poller.is_ready)
        self.assertTrue(exceptions)

    @mock.patch('select.select')
    def test_io_select_poller_eintr(self, mock_select):
        mock_select.side_effect = OSError(EINTR, 'eintr')
        exceptions = []
        poller = SelectPoller(0, exceptions)
        self.assertFalse(poller.is_ready)
        self.assertFalse(exceptions)

    @unittest.skipIf(not hasattr(select, 'poll'), 'poll not available')
    @mock.patch('select.poll')
    def test_io_poll_poller_eintr(self, mock_poll):
        mock_poll().poll.side_effect = OSError(EINTR, 'eintr')
        exceptions = []
        poller = Poller(0, exceptions)
        self.assertFalse(poller.is_ready)
        self.assertFalse(exceptions)

    @unittest.skipIf(not hasattr(select, 'poll'), 'poll not available')
    @mock.patch('select.poll')
    def test_io_poll_poller_raises(self, mock_poll):
        mock_poll().poll.side_effect = select.error('travis-ci')
        exceptions = []
        poller = Poller(0, exceptions)
        self.assertFalse(poller.is_ready)
        self.assertTrue(exceptions)

    @unittest.skipIf(not hasattr(select, 'poll'), 'poll not available')
    @mock.patch('select.poll')
    def test_io_poll_poller_close_when_already_unregistered(self, mock_poll):
        mock_poll().unregister.side_effect = KeyError(11)
        poller = Poller(11, [])

        poller.close()

    def test_io_process_incoming_data_when_poller_nullified(self):
        connection = FakeConnection()

        io = IO(connection.parameters, exceptions=connection.exceptions)
        io._running.set()
        io.poller = None

        io._process_incoming_data()

        self.assertFalse(connection.exceptions)

    def test_io_simple_receive_when_socket_not_set(self):
        connection = FakeConnection()
        io = IO(connection.parameters, exceptions=connection.exceptions)

        self.assertFalse(io.use_ssl)

        self.assertEqual(io._receive(), bytes())
        self.assertRaisesRegex(
            AMQPConnectionError,
            'connection/socket error',
            connection.check_for_errors
        )

    def test_io_receive_log_warning_when_inbound_thread_stopped(self):
        connection = FakeConnection()
        io = IO(connection.parameters, exceptions=connection.exceptions)
        io._running.set()

        self.assertEqual(io._receive(), bytes())
        self.assertRaisesRegex(
            AMQPConnectionError,
            'connection/socket error',
            connection.check_for_errors
        )

        self.assertEqual(
            'Stopping inbound thread due to connection/socket error',
            self.get_last_log()
        )

    def test_io_inbound_thread_records_unexpected_exception(self):
        connection = FakeConnection()

        def crashing_read_impl(_):
            raise RuntimeError('boom')

        io = IO(
            connection.parameters,
            exceptions=connection.exceptions,
            on_read_impl=crashing_read_impl,
        )
        io._running.set()
        io.poller = mock.Mock()
        io.poller.is_ready = True
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        io.socket.recv.return_value = b'payload'

        io._process_incoming_data()

        self.assertFalse(io._running.is_set())
        self.assertRaisesRegex(
            AMQPConnectionError, 'boom', connection.check_for_errors,
        )
        self.assertEqual(
            'Stopping inbound thread due to boom',
            self.get_last_log(),
        )

    def test_io_socket_read_fails(self):
        connection = FakeConnection()
        parameters = FakeConnection().parameters
        parameters['ssl'] = False
        io = IO(parameters, exceptions=connection.exceptions)

        self.assertFalse(io.use_ssl)

        self.assertRaisesRegex(
            socket.error,
            'connection/socket error',
            io._read_from_socket
        )

    def test_io_socket_read_fails_with_ssl(self):
        connection = FakeConnection()
        parameters = FakeConnection().parameters
        parameters['ssl'] = True
        io = IO(parameters, exceptions=connection.exceptions)

        self.assertTrue(io.use_ssl)

        self.assertRaisesRegex(
            socket.error,
            'connection/socket error',
            io._read_from_socket
        )
