import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest import mock
from pamqp.header import ContentHeader
from pamqp import commands
from pamqp.body import ContentBody

import amqpstorm
from amqpstorm import Channel
from amqpstorm import Connection
from amqpstorm import Message
from amqpstorm.exception import AMQPChannelError
from amqpstorm.exception import AMQPConnectionError
from amqpstorm.exception import AMQPError
from amqpstorm.exception import AMQPMessageError
from amqpstorm.tests.utility import FakeConnection
from amqpstorm.tests.utility import FakeFrame
from amqpstorm.tests.utility import TestFramework

RETURNED = (
    commands.Basic.Return(312, 'NO_ROUTE', '', 'travis-ci'),
    ContentHeader(body_size=5),
    ContentBody(b'reply'),
)
CONTENT = (ContentHeader(body_size=4), ContentBody(b'good'))


class ChannelReturnedMessageTests(TestFramework):
    def configure(self):
        self.connection = FakeConnection()
        self.channel = Channel(1, self.connection, rpc_timeout=1)
        self.channel.set_state(self.channel.OPEN)

    def _on_frames(self, *frames):
        for frame in frames:
            self.channel.on_frame(frame)

    def test_content_is_skipped(self):
        for frames in (RETURNED, RETURNED[:2]):
            with self.subTest(frames=len(frames)):
                self._on_frames(*frames)

                self.assertFalse(self.channel._inbound)
                self.assertRaises(AMQPMessageError,
                                  self.channel.check_for_errors)

    def test_raised_before_the_next_delivery(self):
        self._on_frames(*RETURNED, commands.Basic.Deliver('tag', 1), *CONTENT)

        self.assertRaises(AMQPMessageError,
                          self.channel._build_message, True, Message)
        self.assertEqual(self.channel._build_message(True, Message).body,
                         'good')

    def test_raised_before_the_next_request(self):
        for request in (self.channel.basic.get, self.channel.queue.declare):
            with self.subTest(request=request.__name__):
                self._on_frames(*RETURNED)

                self.assertRaises(AMQPMessageError, request, 'travis-ci')
                self.assertFalse(self.connection.frames_out)

    def test_raised_after_confirms_are_enabled(self):
        self._on_frames(*RETURNED)
        self.connection.on_write = lambda *_: self._on_frames(
            commands.Confirm.SelectOk())

        self.assertRaises(AMQPMessageError, self.channel.confirm_deliveries)
        self.assertIsInstance(self.connection.get_last_frame(),
                              commands.Confirm.Select)
        self.assertTrue(self.channel.confirming_deliveries)

    def test_request_is_not_sent_when_closed_while_waiting(self):
        for request in (self.channel.queue.declare, self.channel.close):
            with self.subTest(request=request.__name__):
                self.channel.set_state(self.channel.OPEN)
                with ThreadPoolExecutor(1) as other_thread, self.channel.rpc.lock:
                    response = other_thread.submit(request)
                    time.sleep(0.1)
                    self.channel.set_state(self.channel.CLOSED)

                self.assertRaises(AMQPChannelError, response.result)
                self.assertFalse(self.connection.frames_out)

    def test_does_not_interrupt_a_delivery(self):
        self._on_frames(*RETURNED)
        threading.Timer(
            0.1, self.channel._inbound.append, (ContentBody(b'good'),)).start()

        self.assertEqual(self.channel._build_message_body(4), b'good')
        self.assertRaises(AMQPMessageError, self.channel.check_for_errors)

    def test_does_not_interrupt_basic_get(self):
        def on_get(*_):
            self._on_frames(*RETURNED)
            threading.Timer(0.1, self._on_frames,
                            (commands.Basic.GetOk(1), *CONTENT)).start()

        self.connection.on_write = on_get

        self.assertEqual(self.channel.basic.get('travis-ci').body, 'good')
        self.assertRaises(AMQPMessageError, self.channel.check_for_errors)

    def test_does_not_interrupt_ack(self):
        self._on_frames(*RETURNED)

        self.channel.basic.ack(1)

        self.assertIsInstance(self.connection.get_last_frame(),
                              commands.Basic.Ack)
        self.assertRaises(AMQPMessageError, self.channel.check_for_errors)

    def test_does_not_hide_why_the_channel_was_closed(self):
        self._on_frames(*RETURNED, commands.Channel.Close(404, 'travis-ci'))

        self.assertRaisesRegex(AMQPChannelError, 'closed by remote server',
                               self.channel.check_for_errors)

    def test_raised_by_the_publish_that_was_returned(self):
        confirms = [commands.Basic.Ack(1), commands.Basic.Nack(2)]

        def on_reply():
            if len(confirms) == 2:
                self._on_frames(*RETURNED)
                # Another thread, such as a consumer, should not get the error.
                self.channel.check_for_errors()
            self._on_frames(confirms.pop(0))

        self.connection.on_write = lambda *_: threading.Timer(0.1, on_reply).start()
        self.channel._confirming_deliveries = True

        self.assertRaises(AMQPMessageError, self.channel.basic.publish,
                          'reply', 'travis-ci', mandatory=True)
        self.assertFalse(self.channel.basic.publish('refused', 'travis-ci'))
        self.assertFalse(self.channel.rpc._response)

    def test_publish_removes_its_requests_when_it_fails(self):
        self.channel._confirming_deliveries = True
        self.channel.set_state(self.channel.CLOSED)

        self.assertRaises(AMQPChannelError, self.channel.basic.publish,
                          'travis-ci', 'travis-ci')
        self.assertFalse(self.channel.rpc._request)
        self.assertFalse(self.channel.rpc._response)

    def test_only_raised_by_one_thread(self):
        class Exceptions(list):
            def __bool__(self):
                # Another thread takes the error right after this check.
                return True

        self.channel._exceptions = Exceptions()

        self.assertIsNone(self.channel.check_for_errors())


# The method that changes the channel, its request, and the response.
CHANGES = (
    ('confirm_deliveries', commands.Confirm.Select, commands.Confirm.SelectOk()),
    ('open', commands.Channel.Open, commands.Channel.OpenOk()),
)


class SerializingConnection(FakeConnection):
    """Writes messages like a real connection, but not to a socket."""

    def write_frames(self, channel_id, frames_out):
        self._io.write_to_socket = lambda _: FakeConnection.write_frames(self, channel_id, frames_out)
        Connection.write_frames(self, channel_id, frames_out)


class ChannelLateConfirmTests(TestFramework):
    def configure(self):
        self.connection = SerializingConnection()
        self.channel = Channel(1, self.connection, rpc_timeout=1)
        self.connection._channels[1] = self.channel
        self.channel.set_state(self.channel.OPEN)
        self.channel._confirming_deliveries = True

    def _on_frames(self, *frames):
        for frame in frames:
            self.channel.on_frame(frame)

    def _publish_with_timeout(self):
        self.channel.rpc._timeout = 0
        self.assertRaisesRegex(AMQPChannelError, 'took too long', self.channel.basic.publish, 'first', 'travis-ci')
        self.channel.rpc._timeout = 1
        self.connection.frames_out.clear()
        self.connection.on_write = lambda *_: self._on_frames(commands.Basic.Nack(2))

    def test_next_message_waits_for_the_late_confirm(self):
        for late in (commands.Basic.Ack(1), commands.Basic.Nack(1)):
            with self.subTest(late=late.name):
                self.configure()
                self._publish_with_timeout()

                def on_late_confirm():
                    self.assertFalse(self.connection.frames_out)
                    self.assertFalse(self.channel.rpc.lock.locked())
                    self._on_frames(late)

                timer = threading.Timer(0.1, on_late_confirm)
                timer.start()

                self.assertFalse(self.channel.basic.publish('second', 'travis-ci'))
                timer.join()
                self.assertEqual(len(self.connection.frames_out), 1)

    def test_next_message_does_not_get_the_late_confirm(self):
        self._publish_with_timeout()
        on_frame = self.channel.rpc.on_frame

        def slow_on_frame(frame_in):
            # Another thread has time to send the next message too early.
            time.sleep(0.05)
            return on_frame(frame_in)

        self.channel.rpc.on_frame = slow_on_frame
        with ThreadPoolExecutor(1) as other_thread:
            result = other_thread.submit(self.channel.basic.publish, 'second', 'travis-ci')
            self._on_frames(commands.Basic.Ack(1))

            self.assertFalse(result.result())

    def test_invalid_message_does_not_block_the_next_message(self):
        self.connection.on_write = lambda *_: self._on_frames(commands.Basic.Ack(1))
        for routing_key, headers in (('x' * 256, {}), ('travis-ci', {'key': object()})):
            with self.subTest(headers=headers):
                self.assertRaises(TypeError, self.channel.basic.publish,
                                  'invalid', routing_key, properties={'headers': headers})
                self.assertTrue(self.channel.basic.publish('valid', 'travis-ci'))

    def test_headers_can_change_once_they_are_serialized(self):
        class Headers(dict):
            def items(self):
                items = list(super().items())
                # Another thread adds an invalid header.
                self['key'] = object()
                return items

        self.connection.on_write = lambda *_: self._on_frames(commands.Basic.Ack(1))
        self.assertTrue(self.channel.basic.publish('body', 'travis-ci',
                                                   properties={'headers': Headers(key='travis-ci')}))

    def test_does_not_wait_for_what_is_never_confirmed(self):
        self.channel.write_frames([commands.Basic.Ack(1), commands.Basic.Ack(2)])
        self.channel._confirming_deliveries = False
        self.channel.basic.publish('sent before confirms are enabled', 'travis-ci')
        self.channel._confirming_deliveries = True

        self.connection.on_write = lambda *_: self._on_frames(commands.Basic.Ack(1))
        self.assertTrue(self.channel.basic.publish('body', 'travis-ci'))

    def test_late_confirm_arrives_before_the_next_message(self):
        self._publish_with_timeout()
        self._on_frames(commands.Basic.Ack(1))

        self.assertFalse(self.channel.basic.publish('second', 'travis-ci'))

    def test_returned_message_is_raised_before_it_is_confirmed(self):
        self.connection.on_write = lambda *_: self._on_frames(*RETURNED)
        self.assertRaises(AMQPMessageError, self.channel.basic.publish, 'first', 'travis-ci')
        self.assertFalse(self.channel.exceptions)

        self.channel.rpc._timeout = 0
        self.assertRaisesRegex(AMQPChannelError, 'message not sent', self.channel.basic.publish, 'second', 'travis-ci')

    def test_message_is_not_sent_without_the_late_confirm(self):
        self._publish_with_timeout()
        self._on_frames(*RETURNED)
        self.channel.rpc._timeout = 0

        for _ in range(2):
            self.assertRaisesRegex(AMQPChannelError, 'message not sent', self.channel.basic.publish,
                                   'second', 'travis-ci')
        self.assertFalse(self.connection.frames_out)

    def test_late_return_is_raised_before_the_next_message(self):
        self._publish_with_timeout()
        threading.Timer(0.1, self._on_frames, (*RETURNED, commands.Basic.Ack(1))).start()

        self.assertRaises(AMQPMessageError, self.channel.basic.publish, 'second', 'travis-ci')
        self.assertFalse(self.connection.frames_out)
        self.assertFalse(self.channel.basic.publish('second', 'travis-ci'))

    def test_closed_while_waiting_for_the_late_confirm(self):
        self._publish_with_timeout()
        self.channel.rpc._timeout = 5
        self.connection.on_write = None
        threading.Timer(0.1, self._on_frames, [commands.Channel.Close(404, 'travis-ci')]).start()

        self.assertRaisesRegex(AMQPChannelError, 'closed by remote server', self.channel.basic.publish,
                               'second', 'travis-ci')

    def test_does_not_wait_after_opening_the_channel_again(self):
        self._publish_with_timeout()
        self.channel.rpc_request = mock.Mock()
        self.channel.open()
        self.channel.confirm_deliveries()
        self.connection.on_write = lambda *_: self._on_frames(commands.Basic.Ack(1))

        self.assertTrue(self.channel.basic.publish('second', 'travis-ci'))

    def test_channel_does_not_change_while_a_message_is_sent(self):
        for change, request, response in CHANGES:
            with self.subTest(change=change), ThreadPoolExecutor(1) as other_thread:
                self.configure()
                self.channel._confirming_deliveries = False

                def on_write(_, frame_out):
                    if isinstance(frame_out, request):
                        self._on_frames(response)
                    else:
                        other_thread.submit(getattr(self.channel, change))
                        time.sleep(0.05)
                        self.assertTrue(self.channel.is_open)
                        self.assertFalse(self.channel.confirming_deliveries)

                self.connection.on_write = on_write
                self.assertIsNone(self.channel.basic.publish('body', 'travis-ci'))
            self.assertIsInstance(self.connection.frames_out[1][1], request)

    def test_no_message_is_sent_while_the_channel_changes(self):
        for change, request, response in CHANGES:
            with self.subTest(change=change), ThreadPoolExecutor(1) as other_thread:
                self.configure()
                self.channel._confirming_deliveries = False

                def on_write(_, frame_out):
                    if isinstance(frame_out, request):
                        self._on_frames(response)
                    elif self.channel.confirming_deliveries:
                        self._on_frames(commands.Basic.Ack(1))

                def rpc_request(*args, **kwargs):
                    other_thread.submit(self.channel.basic.publish, 'body', 'travis-ci')
                    time.sleep(0.05)
                    return Channel.rpc_request(self.channel, *args, **kwargs)

                self.connection.on_write = on_write
                self.channel.rpc_request = rpc_request
                getattr(self.channel, change)()
            self.assertIsInstance(self.connection.frames_out[0][1], request)
            self.assertEqual(len(self.connection.frames_out), 2)


class ChannelCloseReasonTests(TestFramework):
    def configure(self):
        self.connection = FakeConnection()
        self.channel = Channel(1, self.connection, rpc_timeout=1)
        self.channel.set_state(self.channel.OPEN)

    def test_kept_when_another_thread_takes_the_error(self):
        def close_channel():
            self.channel.on_frame(commands.Channel.Close(404, 'travis-ci'))

        def close_connection():
            self.connection.exceptions.append(AMQPConnectionError('travis-ci'))
            self.connection._close_remaining_channels()

        for close in (close_channel, close_connection):
            with self.subTest(close=close.__name__):
                self.configure()
                self.connection._channels[1] = self.channel

                class Exceptions(list):
                    def pop(self, *args):
                        # Another thread takes the error, and the channel is closed.
                        self.clear()
                        close()
                        return super().pop(*args)

                self.channel._exceptions = Exceptions([AMQPMessageError('returned')])
                for _ in range(3):
                    self.assertRaisesRegex(AMQPError, 'travis-ci', self.channel.check_for_exceptions)

                self.channel.rpc_request = mock.Mock()
                self.channel.open()
                self.channel._finalize_close()
                self.assertIsNone(self.channel.check_for_exceptions())

    def test_only_raised_once_by_an_open_channel(self):
        # Opened again while the reason was still being set.
        self.channel._set_close_reason(AMQPChannelError('travis-ci'))

        self.assertRaisesRegex(AMQPChannelError, 'travis-ci', self.channel.check_for_errors)
        self.assertIsNone(self.channel.check_for_errors())

    def test_raised_while_another_thread_opens_the_channel_again(self):
        self.channel.set_state(self.channel.CLOSED)
        reasons = [AMQPChannelError('travis-ci'), None]

        with mock.patch.object(Channel, '_close_reason', property(lambda _: reasons.pop(0)), create=True):
            self.assertRaisesRegex(AMQPChannelError, 'travis-ci', self.channel.check_for_exceptions)


class ChannelFrameTests(TestFramework):
    def test_channel_content_frames(self):
        channel = Channel(0, FakeConnection(), rpc_timeout=1)
        channel.set_state(channel.OPEN)

        message = self.message.encode('utf-8')
        message_len = len(message)

        deliver = commands.Basic.Deliver()
        header = ContentHeader(body_size=message_len)
        body = ContentBody(value=message)

        channel.on_frame(deliver)
        channel.on_frame(header)
        channel.on_frame(body)

        for msg in channel.build_inbound_messages(break_on_empty=True):
            self.assertIsInstance(msg.body, str)
            self.assertEqual(msg.body.encode('utf-8'), message)

    def test_channel_basic_cancel_frame(self):
        connection = amqpstorm.Connection('localhost', 'guest', 'guest',
                                          lazy=True)
        channel = Channel(0, connection, rpc_timeout=1)

        channel.on_frame(commands.Basic.Cancel('travis-ci'))

        self.assertEqual(
            self.get_last_log(),
            'Received Basic.Cancel on consumer_tag: travis-ci'
        )

    def test_channel_cancel_ok_frame(self):
        tag = 'travis-ci'
        channel = Channel(0, mock.Mock(name='Connection'), rpc_timeout=1)
        channel.add_consumer_tag(tag)

        channel.on_frame(commands.Basic.CancelOk(tag))

        self.assertFalse(channel.consumer_tags)

    def test_channel_consume_ok_frame(self):
        tag = 'travis-ci'
        channel = Channel(0, mock.Mock(name='Connection'), rpc_timeout=1)

        channel.on_frame(commands.Basic.ConsumeOk(tag))

        self.assertEqual(channel.consumer_tags[0], tag)

    def test_channel_basic_return_frame(self):
        connection = amqpstorm.Connection('localhost', 'guest', 'guest',
                                          lazy=True)
        connection.set_state(connection.OPEN)
        channel = Channel(0, connection, rpc_timeout=1)
        channel.set_state(channel.OPEN)

        channel.on_frame(
            commands.Basic.Return(
                reply_code=500,
                reply_text='travis-ci',
                exchange='exchange',
                routing_key='routing_key'
            )
        )

        self.assertRaisesRegex(
            AMQPMessageError,
            r"Message not delivered: travis-ci \(500\) to queue "
            r"'routing_key' from exchange 'exchange'",
            channel.check_for_errors
        )

    def test_channel_close_frame(self):
        connection = FakeConnection(state=FakeConnection.OPEN)
        channel = Channel(0, connection, rpc_timeout=1)
        channel.set_state(channel.OPEN)

        channel.on_frame(
            commands.Channel.Close(
                reply_code=500,
                reply_text='travis-ci'
            )
        )

        self.assertRaisesRegex(
            AMQPChannelError,
            'Channel 0 was closed by remote server: travis-ci',
            channel.check_for_errors
        )

    def test_channel_error_is_visible_when_state_becomes_closed(self):
        channel = Channel(1, FakeConnection(), rpc_timeout=1)
        channel.set_state(channel.OPEN)
        set_state = channel.set_state
        errors_at_close = []

        def observe_state(state):
            set_state(state)
            if channel.is_closed:
                errors_at_close.extend(channel.exceptions)

        channel.set_state = observe_state
        channel.on_frame(commands.Channel.Close(
            reply_code=406, reply_text='precondition failed'
        ))

        self.assertEqual(len(errors_at_close), 1)
        self.assertIsInstance(errors_at_close[0], AMQPChannelError)
        self.assertEqual(errors_at_close[0].error_code, 406)

    def test_reader_can_reply_while_connection_lock_is_held(self):
        for frame, reply in (
            (commands.Channel.Close(reply_code=406), commands.Channel.CloseOk),
            (commands.Channel.Flow(active=False), commands.Channel.FlowOk),
        ):
            with self.subTest(frame=frame.name):
                connection = FakeConnection()
                channel = Channel(7, connection, rpc_timeout=1)
                channel.set_state(channel.OPEN)
                connection.exceptions.append(AMQPConnectionError('socket reset'))

                with ThreadPoolExecutor(max_workers=1) as reader, connection.lock:
                    reader.submit(channel.on_frame, frame).result(timeout=2)

                channel_id, response = connection.frames_out.pop()
                self.assertEqual(channel_id, 7)
                self.assertIsInstance(response, reply)
                self.assertRaisesRegex(AMQPConnectionError, 'socket reset',
                                       connection.check_for_errors)

    def test_channel_close_frame_when_connection_closed(self):
        connection = FakeConnection(state=FakeConnection.CLOSED)
        channel = Channel(0, connection, rpc_timeout=1)
        channel.set_state(channel.OPEN)

        channel.on_frame(
            commands.Channel.Close(
                reply_code=500,
                reply_text='travis-ci'
            )
        )

        self.assertIsNone(connection.get_last_frame())
        self.assertEqual(
            str(channel.exceptions[0]),
            'Channel 0 was closed by remote server: travis-ci'
        )

    def test_channel_close_frame_socket_write_fail_silently(self):
        connection = FakeConnection(state=FakeConnection.OPEN)
        channel = Channel(0, connection, rpc_timeout=1)
        channel.set_state(channel.OPEN)

        def raise_on_write(*_):
            raise AMQPConnectionError('travis-ci')

        connection.write_frame = raise_on_write

        channel.on_frame(
            commands.Channel.Close(
                reply_code=500,
                reply_text='travis-ci'
            )
        )

        self.assertIsNone(connection.get_last_frame())
        self.assertEqual(
            str(channel.exceptions[0]),
            'Channel 0 was closed by remote server: travis-ci'
        )

    def test_channel_flow_frame(self):
        connection = FakeConnection()
        connection.set_state(connection.OPEN)
        channel = Channel(0, connection, rpc_timeout=1)
        channel.set_state(channel.OPEN)

        channel.on_frame(commands.Channel.Flow())

        self.assertIsInstance(
            connection.get_last_frame(),
            commands.Channel.FlowOk
        )

    def test_channel_unhandled_frame(self):
        connection = amqpstorm.Connection('localhost', 'guest', 'guest',
                                          lazy=True)
        channel = Channel(0, connection, rpc_timeout=1)

        channel.on_frame(FakeFrame())

        self.assertEqual(
            self.get_last_log(),
            "[Channel0] Unhandled Frame: FakeFrame -- "
            "{'data_1': 'hello world'}"
        )
