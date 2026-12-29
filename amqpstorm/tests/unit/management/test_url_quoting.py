from amqpstorm.management.basic import Basic
from amqpstorm.management.channel import Channel
from amqpstorm.management.connection import Connection
from amqpstorm.management.exchange import Exchange
from amqpstorm.management.queue import Queue
from amqpstorm.management.user import User
from amqpstorm.tests.utility import TestFramework


class RecordingHTTPClient(object):
    """Records the path of every request."""

    def __init__(self):
        self.paths = []

    def _record(self, path, *_, **__):
        self.paths.append(path)
        return []

    get = post = put = delete = _record


class UrlQuotingTests(TestFramework):
    def test_queue_names_are_quoted(self):
        client = RecordingHTTPClient()
        api = Queue(client)

        api.get('a/b#c', virtual_host='/')
        api.declare('a/b#c', virtual_host='/')
        api.delete('a/b#c', virtual_host='/')
        api.purge('a/b#c', virtual_host='/')
        api.bindings('a/b#c', virtual_host='/')
        api.bind('a/b#c', 'ex?1', virtual_host='/')
        api.unbind('a/b#c', 'ex?1', properties_key='key', virtual_host='/')

        self.assertEqual(client.paths, [
            'queues/%2F/a%2Fb%23c',
            'queues/%2F/a%2Fb%23c',
            'queues/%2F/a%2Fb%23c',
            'queues/%2F/a%2Fb%23c/contents',
            'queues/%2F/a%2Fb%23c/bindings',
            'bindings/%2F/e/ex%3F1/q/a%2Fb%23c',
            'bindings/%2F/e/ex%3F1/q/a%2Fb%23c/key',
        ])

    def test_exchange_names_are_quoted(self):
        client = RecordingHTTPClient()
        api = Exchange(client)

        api.get('ex/1', virtual_host='/')
        api.declare('ex/1', virtual_host='/')
        api.delete('ex/1', virtual_host='/')
        api.bindings('ex/1', virtual_host='/')
        api.bind(destination='ex#2', source='ex/1', virtual_host='/')
        api.unbind(destination='ex#2', source='ex/1', properties_key='key',
                   virtual_host='/')

        self.assertEqual(client.paths, [
            'exchanges/%2F/ex%2F1',
            'exchanges/%2F/ex%2F1',
            'exchanges/%2F/ex%2F1',
            'exchanges/%2F/ex%2F1/bindings/source',
            'bindings/%2F/e/ex%2F1/e/ex%232',
            'bindings/%2F/e/ex%2F1/e/ex%232/key',
        ])

    def test_queue_unbind_key_is_quoted(self):
        client = RecordingHTTPClient()
        api = Queue(client)

        api.unbind('queue', 'ex', routing_key='logs.#', virtual_host='/')
        api.unbind('queue', 'ex', properties_key='a/b.#', virtual_host='/')

        self.assertEqual(client.paths, [
            'bindings/%2F/e/ex/q/queue/logs.%23',
            'bindings/%2F/e/ex/q/queue/a%2Fb.%23',
        ])

    def test_exchange_unbind_key_is_quoted(self):
        client = RecordingHTTPClient()
        api = Exchange(client)

        api.unbind(destination='dst', source='src', routing_key='logs.#',
                   virtual_host='/')
        api.unbind(destination='dst', source='src', properties_key='a/b.#',
                   virtual_host='/')

        self.assertEqual(client.paths, [
            'bindings/%2F/e/src/e/dst/logs.%23',
            'bindings/%2F/e/src/e/dst/a%2Fb.%23',
        ])

    def test_unbind_without_routing_key(self):
        client = RecordingHTTPClient()

        Queue(client).unbind('queue', 'ex')
        Exchange(client).unbind(destination='dst', source='src')

        self.assertEqual(client.paths, [
            'bindings/%2F/e/ex/q/queue/~',
            'bindings/%2F/e/src/e/dst/~',
        ])

    def test_basic_get_queue_name_is_quoted(self):
        client = RecordingHTTPClient()

        Basic(client).get('a/b', virtual_host='/')

        self.assertEqual(client.paths, ['queues/%2F/a%2Fb/get'])

    def test_user_names_are_quoted(self):
        client = RecordingHTTPClient()
        api = User(client)

        api.get('me@x/y')
        api.create('me@x/y', 'secret')
        api.delete('me@x/y')
        api.get_permission('me@x/y', '/')
        api.get_permissions('me@x/y')
        api.set_permission('me@x/y', '/')
        api.delete_permission('me@x/y', '/')

        self.assertEqual(client.paths, [
            'users/me%40x%2Fy',
            'users/me%40x%2Fy',
            'users/me%40x%2Fy',
            'permissions/%2F/me%40x%2Fy',
            'users/me%40x%2Fy/permissions',
            'permissions/%2F/me%40x%2Fy',
            'permissions/%2F/me%40x%2Fy',
        ])

    def test_connection_and_channel_names_are_quoted(self):
        client = RecordingHTTPClient()

        Connection(client).get('127.0.0.1:5000 -> 127.0.0.1:5672')
        Channel(client).get('127.0.0.1:5000 -> 127.0.0.1:5672 (1)')

        self.assertEqual(client.paths, [
            'connections/127.0.0.1%3A5000%20-%3E%20127.0.0.1%3A5672',
            'channels/127.0.0.1%3A5000%20-%3E%20127.0.0.1%3A5672%20%281%29',
        ])
