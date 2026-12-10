#!/usr/bin/env python3
import concurrent.futures
import unittest
from unittest.mock import patch

from npc_enrollment import Enrollment


class FakeNPS(Enrollment):
    def __init__(self):
        super().__init__({'device_secret': 'test-only', 'server': 'example.test:8024'})
        self.clients = []
        self.tasks = []
        self.attempts = []
        self.busy = set()
        self.reject = None

    def api(self, path, fields):
        if path == '/client/list':
            return {'rows': [c for c in self.clients if c['VerifyKey'] == fields['search']]}
        if path == '/client/add':
            self.clients.append({'Id': len(self.clients) + 1, 'Node': 'test-node',
                                 'VerifyKey': fields['vkey'], 'Remark': fields['remark']})
            return {'status': 1}
        if path == '/index/gettunnel':
            tasks = [t for t in self.tasks if fields.get('client_id') in (None, t['Client']['Id'])]
            return {'total': len(tasks), 'rows': tasks[fields['offset']:fields['offset'] + fields['limit']]}
        if path == '/index/add':
            port = fields['port']
            self.attempts.append(port)
            if self.reject:
                return {'status': 0, 'msg': self.reject}
            if port in self.busy:
                return {'status': 0, 'msg': 'The port has been occupied'}
            task = {'Id': len(self.tasks) + 1, 'Port': port, 'Mode': fields['type'],
                    'Status': True, 'Client': {'Id': fields['client_id']},
                    'Target': {'TargetStr': fields['target'], 'LocalProxy': False}}
            self.tasks.append(task)
            return {'status': 1, 'id': task['Id']}
        raise AssertionError(path)


class EnrollmentTests(unittest.TestCase):
    def setUp(self):
        self.shuffle = patch('npc_enrollment.secrets.SystemRandom')
        self.shuffle.start()  # Keep candidate order stable for collision checks.
        self.addCleanup(self.shuffle.stop)

    def test_skip_configured_and_os_occupied_ports_and_reuse(self):
        api = FakeNPS()
        api.tasks.append({'Id': 1, 'Port': 19000, 'Mode': 'tcp', 'Client': {'Id': 99}})
        api.busy.add(19001)
        first = api.register('a' * 32, 'actual-hostname')
        second = api.register('a' * 32, 'actual-hostname')
        self.assertEqual(api.attempts, [19001, 19002])
        self.assertEqual(first['ssh_port'], 19002)
        self.assertEqual(first['ssh_target'], '127.0.0.1:22')
        self.assertEqual(api.clients[0]['Remark'], 'actual-hostname')
        self.assertEqual(first['tunnel_id'], second['tunnel_id'])
        self.assertEqual(first['client_id'], second['client_id'])
        self.assertEqual(len(api.clients), 1)
        self.assertEqual(len(api.tasks), 2)

    def test_exhausted_range_does_not_allocate_outside_range(self):
        api = FakeNPS()
        api.tasks = [{'Id': p, 'Port': p, 'Client': {'Id': 99}} for p in range(19000, 20000)]
        with self.assertRaisesRegex(RuntimeError, 'No available SSH port'):
            api.register('b' * 32, 'host')
        self.assertEqual(api.attempts, [])

    def test_unrelated_error_does_not_retry_all_ports(self):
        api = FakeNPS()
        api.reject = 'The number of tunnels exceeds the limit'
        with self.assertRaisesRegex(RuntimeError, 'rejected SSH tunnel'):
            api.register('c' * 32, 'host')
        self.assertEqual(api.attempts, [19000])

    def test_disabled_existing_tunnel_is_not_duplicated(self):
        api = FakeNPS()
        api.register('d' * 32, 'host')
        api.tasks[0]['Status'] = False
        with self.assertRaisesRegex(RuntimeError, 'disabled'):
            api.register('d' * 32, 'host')
        self.assertEqual(len(api.tasks), 1)

    def test_concurrent_retries_create_one_client_and_tunnel(self):
        api = FakeNPS()
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: api.register('e' * 32, 'host'), range(4)))
        self.assertEqual(len(api.clients), 1)
        self.assertEqual(len(api.tasks), 1)
        self.assertEqual(len({r['ssh_port'] for r in results}), 1)


if __name__ == '__main__':
    unittest.main()
