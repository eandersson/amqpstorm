import datetime
import socket
import struct
import threading
from unittest import mock

from pamqp import body as pamqp_body
from pamqp import commands
from pamqp import frame as pamqp_frame
from pamqp import header as pamqp_header
from pamqp import heartbeat as pamqp_heartbeat
from pamqp.commands import Basic as spec_basic

from amqpstorm import Channel
from amqpstorm import Connection
from amqpstorm import compatibility
from amqpstorm.base import MAX_CHANNELS
from amqpstorm.exception import AMQPChannelError
from amqpstorm.exception import AMQPConnectionError
from amqpstorm.io import IO
from amqpstorm.tests.utility import TestFramework


class ConnectionTests(TestFramework):
    def test_connection_with_statement(self):
        with Connection('127.0.0.1', 'guest', 'guest', lazy=True) as con:
            self.assertIsInstance(con, Connection)

    def test_connection_with_statement_when_failing(self):
        try:
            with Connection('127.0.0.1', 'guest', 'guest', lazy=True) as con:
                con.exceptions.append(AMQPConnectionError('travis-ci'))
                con.check_for_errors()
        except AMQPConnectionError as why:
            self.assertIsInstance(why, AMQPConnectionError)

        self.assertEqual(self.get_last_log(),
                         'Closing connection due to an unhandled exception: '
                         'travis-ci')

    def test_connection_server_is_blocked_default_value(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        self.assertEqual(connection.is_blocked, False)

    def test_connection_server_properties_default_value(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        self.assertEqual(connection.server_properties, {})

    def test_connection_socket_property(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection._io.socket = 'FakeSocket'
        self.assertEqual(connection.socket, 'FakeSocket')

    def test_connection_socket_none_when_closed(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        self.assertFalse(connection.socket)

    def test_connection_fileno_property(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPENING)
        io = IO(connection.parameters, [])
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        connection._io = io
        io.socket.fileno.return_value = 5

        self.assertEqual(connection.fileno, 5)

    def test_connection_fileno_none_when_closed(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        self.assertIsNone(connection.fileno)

    def test_connection_close_state(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(Connection.OPEN)
        connection.close()

        self.assertTrue(connection.is_closed)

    def test_connection_close_sets_user_closed_flag(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(Connection.OPEN)

        self.assertFalse(connection._user_closed)
        connection.close()
        self.assertTrue(connection._user_closed)

    def test_connection_open_clears_user_closed_flag(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection._io = mock.Mock()
        connection._wait_for_connection_state = mock.Mock()
        connection.set_state(Connection.OPEN)
        connection.close()
        self.assertTrue(connection._user_closed)

        connection._user_closed = True
        try:
            connection.open()
        except Exception:
            pass

        self.assertFalse(connection._user_closed)

    def test_connection_open_channel_on_closed_connection(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        self.assertRaises(AMQPConnectionError, connection.channel)

    def test_connection_rejects_new_channel_while_closing(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.CLOSING)

        self.assertRaises(AMQPConnectionError, connection.channel, lazy=True)
        self.assertFalse(connection.channels)

    def test_connection_basic_read_buffer(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        cancel_ok_frame = spec_basic.CancelOk(consumer_tag='').marshal()

        self.assertEqual(connection._read_buffer(cancel_ok_frame), b'\x00')

    def test_connection_basic_read_buffer_in_one_go(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        data_in = (
            b'\x02\x00\x01\x00\x00\x00\x83\x00<\x00\x00\x00\x00\x00\x00\x00'
            b'\x00\x00\x0c\xe4\xc0\ntext/plain\x05utf-8\x00\x00\x00\x0e\x03'
            b'keyS\x00\x00\x00\x05value$c2ab75b3-5641-43ae-85a0-79e5ff6b1044'
            b'$9d5a550d-c91d-493d-8a71-b606f0a64080\x00\x00\x00\x00a6\xac\x87'
            b'\xce\x03\x00\x01\x00\x00\x00\x0cHello World!\xce'
        )

        data_in = connection._read_buffer(data_in)
        self.assertFalse(data_in)

    def test_connection_send_handshake(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        def on_write_to_socket(message):
            self.assertEqual(message, b'AMQP\x00\x00\t\x01')

        connection._io.write_to_socket = on_write_to_socket

        self.assertIsNone(connection._send_handshake())

    def test_connection_handle_read_buffer_none_returns_none(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        self.assertIsNone(connection._read_buffer(None))

    def test_connection_basic_handle_amqp_frame(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        payload = (
            b'\x01\x00\x00\x00\x00\x00\x0c\x00\n\x00\x1e\x00\x00\x00'
            b'\x02\x00\x00\x00<\xce'
        )

        data_in, channel_id, frame_in = connection._handle_amqp_frame(payload)

        self.assertEqual(data_in, b'')
        self.assertEqual(channel_id, 0)
        self.assertIsInstance(frame_in, commands.Connection.Tune)

    def test_connection_handle_amqp_frame_none_returns_none(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        result = connection._handle_amqp_frame(b'')

        self.assertEqual(result[0], b'')
        self.assertIsNone(result[1])
        self.assertIsNone(result[2])

    @staticmethod
    def _marshal_invalid_utf8(*frames):
        """Marshal frames, with any 'XX' replaced by invalid utf-8."""
        payload = b''.join(pamqp_frame.marshal(frame, 1) for frame in frames)
        return payload.replace(b'\x02XX', b'\x02\xff\xfe')

    def test_connection_undecodable_properties_are_dropped(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        timestamp = datetime.datetime(2020, 1, 1, tzinfo=datetime.UTC)
        packed_timestamp = struct.pack('>Q', int(timestamp.timestamp()))
        nested_headers = {}
        for _ in range(200):
            nested_headers = {'travis-ci': nested_headers}

        for properties in ({'content_type': 'XX', 'message_id': 'travis-ci'},
                           {'headers': {'XX': 1}},
                           {'headers': nested_headers},
                           {'timestamp': timestamp}):
            with self.subTest(property_names=list(properties)):
                payload = self._marshal_invalid_utf8(pamqp_header.ContentHeader(
                    body_size=9,
                    properties=commands.Basic.Properties(**properties)))
                payload = payload.replace(packed_timestamp, b'\xff' * 8)

                data_in, channel_id, frame_in = (
                    connection._handle_amqp_frame(payload + b'next'))

                self.assertEqual(data_in, b'next')
                self.assertEqual(channel_id, 1)
                self.assertEqual(frame_in.body_size, 9)
                self.assertEqual(frame_in.properties,
                                 commands.Basic.Properties())
                self.assertIn('[Channel1] Dropped message properties',
                              self.get_last_log())

    def test_connection_unexpected_decode_error_drops_properties(self):
        """Windows raises OSError when a timestamp is out of range."""
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        payload = pamqp_frame.marshal(
            pamqp_header.ContentHeader(body_size=9), 1)

        with mock.patch.object(pamqp_frame, 'unmarshal', side_effect=OSError):
            _, _, frame_in = connection._handle_amqp_frame(payload)

        self.assertEqual(frame_in.body_size, 9)
        self.assertIn('[Channel1] Dropped message properties',
                      self.get_last_log())

    def test_connection_undecodable_routing_key_is_dropped(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        for frame in (commands.Basic.Deliver('tag', 1, True, 'travis', 'XX'),
                      commands.Basic.GetOk(1, True, 'travis', 'XX', 300)):
            with self.subTest(frame.name):
                payload = self._marshal_invalid_utf8(frame)

                data_in, channel_id, frame_in = (
                    connection._handle_amqp_frame(payload + b'next'))

                self.assertEqual(data_in, b'next')
                self.assertEqual(channel_id, 1)
                self.assertEqual(dict(frame_in),
                                 {**dict(frame), 'routing_key': ''})
                self.assertIn('[Channel1] Dropped message properties',
                              self.get_last_log())

    def test_connection_read_buffer_split_at_any_byte(self):
        self.disable_logging_validation()
        payload = pamqp_frame.marshal(pamqp_heartbeat.Heartbeat(), 0)
        payload += self._marshal_invalid_utf8(
            commands.Basic.Deliver('tag', 1, routing_key='XX'),
            pamqp_header.ContentHeader(
                body_size=9, properties=commands.Basic.Properties('XX')),
            pamqp_body.ContentBody(b'travis-ci'))

        for split in range(1, len(payload)):
            with self.subTest(split=split):
                connection = Connection('127.0.0.1', 'guest', 'guest',
                                        lazy=True)
                connection.set_state(connection.OPEN)
                channel = connection._channels[1] = mock.Mock(spec=Channel)

                data_in = connection._read_buffer(payload[:split])
                data_in = connection._read_buffer(data_in + payload[split:])

                self.assertEqual(data_in, b'')
                self.assertEqual(
                    [call.args[0].name for call in
                     channel.on_frame.call_args_list],
                    ['Basic.Deliver', 'ContentHeader', 'ContentBody'])

    def test_connection_malformed_frame_raises(self):
        def get_payload(frame):
            return self._marshal_invalid_utf8(frame)[7:-1]

        def marshal(frame_type, payload, frame_end=b'\xce'):
            header = struct.pack('>BHI', frame_type, 1, len(payload))
            return header + payload + frame_end

        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        header = get_payload(pamqp_header.ContentHeader())
        bad_header = get_payload(pamqp_header.ContentHeader(
            properties=commands.Basic.Properties(content_type='XX')))
        deliver = get_payload(commands.Basic.Deliver('tag', 1, False, '', 'XX'))
        get_ok = get_payload(commands.Basic.GetOk(1, False, '', 'XX', 300))
        bad_tag = get_payload(commands.Basic.Deliver('XX', 1, False, '', 'key'))
        frames = {
            'unknown frame type': marshal(9, deliver),
            'unknown method': marshal(1, b'\xff' * 4),
            'empty body': marshal(3, b''),
            'truncated content header': marshal(2, header[:-1]),
            'truncated property flags': marshal(2, header[:-1] + b'\x01'),
            'invalid content header class': marshal(2, b'\x00\x0a' + bad_header[2:]),
            'invalid content header weight': marshal(2, bad_header[:3] + b'\x01' + bad_header[4:]),
            'truncated deliver': marshal(1, deliver[:8]),
            'truncated routing key': marshal(1, deliver[:-1]),
            'missing message count': marshal(1, get_ok[:-4]),
            'invalid consumer tag': marshal(1, bad_tag),
            'invalid frame end': marshal(1, deliver, b'\x00'),
        }
        for name, payload in frames.items():
            with self.subTest(name):
                self.assertRaises(Exception, connection._read_buffer, payload)

    def test_connection_protocol_header_is_not_buffered(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        data_in, channel_id, frame_in = connection._handle_amqp_frame(
            b'AMQP\x00\x00\x09\x01')

        self.assertEqual(data_in, b'')
        self.assertEqual(channel_id, 0)
        self.assertIsInstance(frame_in, pamqp_header.ProtocolHeader)

    def test_connection_wait_for_connection(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPENING)
        io = IO(connection.parameters, [])
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        connection._io = io

        self.assertFalse(connection.is_open)

        def set_state_to_open(conn):
            conn.set_state(conn.OPEN)

        threading.Timer(function=set_state_to_open,
                        interval=0.1, args=(connection,)).start()
        connection._wait_for_connection_state(connection.OPEN)

        self.assertTrue(connection.is_open)

    def test_connection_wait_for_connection_does_raise_on_error(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPENING)

        connection.exceptions.append(AMQPConnectionError('travis-ci'))

        self.assertRaises(
            AMQPConnectionError, connection._wait_for_connection_state,
            connection.OPEN, 0.1
        )

    def test_connection_wait_for_connection_raises_on_timeout(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', timeout=0.1,
                                lazy=True)
        connection.set_state(connection.OPENING)
        io = IO(connection.parameters, [])
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        connection._io = io

        self.assertRaises(
            AMQPConnectionError,
            connection._wait_for_connection_state,
            connection.OPEN, 0.1
        )

    def test_connection_open(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        io = IO(connection.parameters, [])
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        connection._io = io

        def open():
            pass

        def on_write_to_socket(_):
            connection.set_state(connection.OPEN)

        connection._io.open = open
        connection._io.start_inbound = lambda: None
        connection._io.write_to_socket = on_write_to_socket

        self.assertTrue(connection.is_closed)

        connection.open()

        self.assertTrue(connection.is_open)

    def test_connection_reports_io_errors_across_reopen(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', heartbeat=0,
                                lazy=True)
        io = connection._io
        sock = mock.Mock(spec=socket.socket)
        sock.send.side_effect = len
        io._find_address_and_connect = mock.Mock(return_value=sock)
        io.start_inbound = lambda: connection.set_state(connection.OPEN)

        connection.open()
        channel = connection.channel(lazy=True)
        channel.set_state(channel.OPEN)
        sock.recv.side_effect = ConnectionResetError('connection reset by peer')
        io._receive()

        self.assertRaisesRegex(AMQPConnectionError, 'connection reset by peer',
                               channel.basic.publish, b'message', 'queue')
        self.assertTrue(connection.is_closed)

        connection.open()
        self.assertFalse(connection.exceptions)
        with mock.patch('select.select', side_effect=OSError('poll failed')):
            self.assertFalse(io.poller.is_ready)
        self.assertRaisesRegex(AMQPConnectionError, 'poll failed',
                               connection.check_for_errors)

    def test_connection_close_ok_stops_inbound_before_eof(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.CLOSING)
        io = connection._io
        io._running.set()
        io.poller = mock.Mock(is_ready=True)
        io.socket = mock.Mock(spec=socket.socket)
        io.socket.recv.side_effect = [
            pamqp_frame.marshal(commands.Connection.CloseOk(), 0), b''
        ]

        io._process_incoming_data()

        self.assertTrue(connection.is_closed)
        self.assertFalse(connection.exceptions)
        io.socket.recv.assert_called_once()

    def test_connection_close(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)
        io = IO(connection.parameters, [])
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        connection._io = io

        # Create some fake channels.
        for index in range(10):
            connection._channels[index + 1] = Channel(
                index + 1, connection, 360)

        def on_write(frame_out):
            self.assertIsInstance(frame_out, commands.Connection.Close)
            connection._channel0._close_connection_ok()

        connection._channel0._write_frame = on_write

        self.assertFalse(connection.is_closed)

        connection.close()

        # Make sure all the fake channels were closed as well.
        for index in range(10):
            self.assertNotIn(index + 1, connection._channels)

        self.assertTrue(connection.is_closed)

    def test_connection_close_when_already_closed(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)
        io = IO(connection.parameters, [])
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        connection._io = io

        connection.set_state(connection.CLOSED)

        # Create some fake channels.
        for index in range(10):
            connection._channels[index + 1] = Channel(
                index + 1, connection, 360)

        def state_set(state):
            self.assertEqual(state, connection.CLOSED)

        connection.set_state = state_set

        self.assertTrue(connection.is_closed)

        connection.close()

        # Make sure all the fake channels were closed as well.
        for index in range(10):
            self.assertNotIn(index + 1, connection._channels)

        self.assertFalse(connection._channels)
        self.assertTrue(connection.is_closed)

    def test_connection_close_handles_raise_on_write(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)
        io = IO(connection.parameters, [])
        io.socket = mock.Mock(name='socket', spec=socket.socket)
        connection._io = io

        # Create some fake channels.
        for index in range(10):
            connection._channels[index + 1] = Channel(
                index + 1, connection, 360)

        def raise_on_write(_):
            raise AMQPConnectionError('travis-ci')

        connection._channel0._write_frame = raise_on_write

        self.assertFalse(connection.is_closed)

        connection.close()

        # Make sure all the fake channels were closed as well.
        for index in range(10):
            self.assertNotIn(index + 1, connection._channels)

        self.assertFalse(connection._channels)
        self.assertTrue(connection.is_closed)

    def test_connection_close_channels(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)

        channel_1 = Channel(1, connection, 360)
        channel_2 = Channel(2, connection, 360)
        channel_3 = Channel(3, connection, 360)

        channel_1.set_state(Channel.CLOSED)
        channel_2.set_state(Channel.CLOSED)
        channel_2.set_state(Channel.OPEN)

        connection._channels[1] = channel_1
        connection._channels[2] = channel_2
        connection._channels[3] = channel_3

        connection._close_remaining_channels()

        self.assertTrue(channel_1.is_closed)
        self.assertTrue(channel_2.is_closed)
        self.assertTrue(channel_3.is_closed)

        self.assertFalse(connection._channels)

    def test_connection_close_channels_keeps_the_original_reason(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        channel = Channel(1, connection, 360)
        connection._channels[1] = channel
        connection.exceptions.append(AMQPConnectionError('travis-ci'))

        channel.on_frame(commands.Channel.Close(404, 'not found'))
        connection._close_remaining_channels()

        self.assertRaisesRegex(AMQPChannelError, 'not found',
                               channel.check_for_exceptions)

    def test_connection_closed_on_exception(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)
        connection.exceptions.append(AMQPConnectionError('travis-ci'))

        self.assertTrue(connection.is_open)
        self.assertRaises(AMQPConnectionError, connection.check_for_errors)
        self.assertTrue(connection.is_closed)

    def test_connection_heartbeat_stopped_on_close(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)
        connection.heartbeat.start(connection.exceptions)
        connection.exceptions.append(AMQPConnectionError('travis-ci'))

        self.assertTrue(connection.heartbeat._running.is_set())

        self.assertRaises(AMQPConnectionError, connection.check_for_errors)

        self.assertFalse(connection.heartbeat._running.is_set())

    def test_connection_open_new_channel(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)

        def on_open_ok(_, frame_out):
            self.assertIsInstance(frame_out, commands.Channel.Open)
            connection._channels[1].on_frame(commands.Channel.OpenOk())

        connection.write_frame = on_open_ok

        connection.channel()

    def test_connection_get_first_channel_id(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        self.assertEqual(connection._last_channel_id, None)
        self.assertEqual(
            connection._get_next_available_channel_id(), 1
        )
        self.assertEqual(connection._last_channel_id, 1)

    def test_connection_get_channel_ids(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        self.assertEqual(connection._last_channel_id, None)
        channel = Channel(1, connection, 1)
        channel.set_state(channel.OPEN)
        connection._channels[1] = channel

        for index in range(2, 100):
            channel_id = connection._get_next_available_channel_id()
            channel = Channel(channel_id, connection, 1)
            channel.set_state(channel.OPEN)
            connection._channels[channel_id] = channel
            self.assertEqual(
                channel_id, index
            )
            self.assertEqual(connection._last_channel_id, index)

    def test_connection_avoid_conflicts_with_channel_ids(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)

        for index in compatibility.RANGE(1, 301):
            channel = Channel(index, connection, 1)
            channel.set_state(channel.OPEN)
            connection._channels[index] = channel
        for index in compatibility.RANGE(302, 65535):
            channel = Channel(index, connection, 1)
            channel.set_state(channel.OPEN)
            connection._channels[index] = channel

        channel = connection.channel(lazy=True)
        channel.set_state(channel.OPEN)
        last_channel_id = int(channel)

        self.assertEqual(
            last_channel_id, 301
        )
        self.assertEqual(connection._last_channel_id, 301)

        channel = connection.channel(lazy=True)
        channel.set_state(channel.OPEN)
        last_channel_id = int(channel)

        self.assertEqual(
            last_channel_id, 65535
        )
        self.assertEqual(connection._last_channel_id, 65535)

    def test_connection_reuse_predictable(self):
        max_channels = 1024
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection._channel0.max_allowed_channels = max_channels
        connection.set_state(connection.OPEN)

        for _ in compatibility.RANGE(max_channels):
            channel = connection.channel(lazy=True)
            channel.set_state(channel.OPEN)

        ids_to_close = [2, 8, 16, 32, 64, 128, 256, 512, 768, 1024]

        for channel_id in ids_to_close:
            connection._channels[channel_id].set_state(Channel.CLOSED)

        for _ in ids_to_close:
            channel = connection.channel(lazy=True)
            channel.set_state(channel.OPEN)
            self.assertIn(int(channel), ids_to_close)

    def test_connection_reuse_old_closed_channels(self):
        max_channels = 1024
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection._channel0.max_allowed_channels = max_channels
        connection.set_state(connection.OPEN)

        for _ in compatibility.RANGE(max_channels):
            channel = connection.channel(lazy=True)
            channel.set_state(channel.OPEN)

        ids_to_close = [2, 8, 16, 32, 64, 128, 256, 512, 768, 1024]

        for _ in range(100):
            for channel_id in ids_to_close:
                connection._channels[channel_id].set_state(Channel.CLOSED)

            for _ in ids_to_close:
                self.assertIn(
                    int(connection.channel(lazy=True)), ids_to_close
                )

    def test_connection_close_old_ids_with_channel_deleted(self):
        max_channels = 1024
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection._channel0.max_allowed_channels = max_channels
        connection.set_state(connection.OPEN)

        for _ in compatibility.RANGE(max_channels):
            channel = connection.channel(lazy=True)
            channel.set_state(channel.OPEN)

        ids_to_close = [2, 8, 16, 32, 64, 128, 256, 512, 768, 1024]

        for _ in range(100):
            for channel_id in ids_to_close:
                del connection._channels[channel_id]

            self.assertEqual(len(connection._channels),
                             max_channels - len(ids_to_close))

            for _ in ids_to_close:
                channel = connection.channel(lazy=True)
                channel.set_state(channel.OPEN)

                self.assertIn(int(channel), ids_to_close)

            self.assertEqual(len(connection._channels), max_channels)

    def test_connection_dont_reuse_when_not_closed(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)

        # Open Channel 1
        channel1 = connection.channel(lazy=True)
        channel1.set_state(Channel.OPEN)

        # Open Channel 2 (but leave it closed)
        channel2 = connection.channel(lazy=True)
        channel2.set_state(Channel.CLOSED)

        self.assertEqual(2, int(channel2))

        # Channel 2 is re-used
        channel2 = connection.channel(lazy=True)
        channel2.set_state(Channel.OPEN)

        self.assertEqual(2, int(channel2))

        # New channel id is used for the third channel
        channel3 = connection.channel(lazy=True)
        channel3.set_state(Channel.OPEN)

        self.assertEqual(3, int(channel3))

        # We should now have three channels.
        self.assertEqual(3, len(connection._channels))

    def test_connection_open_many_channels(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)

        for index in compatibility.RANGE(MAX_CHANNELS - 1):
            channel = connection.channel(lazy=True)
            channel.set_state(channel.OPEN)
            self.assertEqual(int(channel), index + 1)

    def test_connection_maximum_channels_reached(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)

        for index in compatibility.RANGE(MAX_CHANNELS):
            channel_id = connection._get_next_available_channel_id()
            channel = Channel(channel_id, connection, 1)
            channel.set_state(channel.OPEN)
            connection._channels[channel_id] = channel

            self.assertEqual(connection._last_channel_id, index + 1)

        self.assertRaisesRegex(
            AMQPConnectionError,
            'reached the maximum number of channels %d' % MAX_CHANNELS,
            connection.channel, lazy=True)

    def test_connection_close_during_channel_cleanup(self):
        connection = Connection('127.0.0.1', 'guest', 'guest', lazy=True)
        connection.set_state(connection.OPEN)
        first = connection.channel(lazy=True)
        first.set_state(first.OPEN)
        second = connection.channel(lazy=True)
        second.set_state(second.OPEN)
        set_state = first.set_state

        def close_again(state):
            first.set_state = set_state
            set_state(state)
            connection.close()

        first.set_state = close_again
        connection.close()

        self.assertTrue(first.is_closed)
        self.assertTrue(second.is_closed)
        self.assertFalse(connection.channels)
