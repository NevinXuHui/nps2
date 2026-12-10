#!/usr/bin/env python3
"""Provision NPC clients through an authenticated NPS management API."""
import hashlib
import hmac
import http.server
import json
import os
from pathlib import Path
import re
import secrets
import socketserver
import sys
import threading
import time
import urllib.parse
import urllib.request


class Enrollment:
    def __init__(self, config):
        self.config = config
        self.lock = threading.Lock()
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def api(self, path, fields):
        stamp = str(int(time.time()))
        auth = hashlib.md5((self.config['api_key'] + stamp).encode()).hexdigest()
        query = urllib.parse.urlencode({'auth_key': auth, 'timestamp': stamp})
        url = self.config['api_url'].rstrip('/') + path + '?' + query
        request = urllib.request.Request(url, data=urllib.parse.urlencode(fields).encode())
        with self.http.open(request, timeout=20) as response:
            return json.load(response)

    def tunnels(self, client_id=None):
        rows = []
        offset = 0
        while True:
            fields = {'offset': offset, 'limit': 500}
            if client_id is not None:
                fields['client_id'] = client_id
            result = self.api('/index/gettunnel', fields)
            batch = result.get('rows')
            if not isinstance(batch, list):
                raise RuntimeError('NPS tunnel list unavailable')
            rows.extend(batch)
            offset += len(batch)
            if offset >= int(result.get('total', len(rows))):
                return rows
            if not batch:
                raise RuntimeError('Incomplete NPS tunnel list')

    def ssh_tunnel(self, client, hostname):
        def matches(tunnel):
            target = tunnel.get('Target') or {}
            return ((tunnel.get('Client') or {}).get('Id') == client['Id']
                    and tunnel.get('Mode') == 'tcp'
                    and 19000 <= int(tunnel.get('Port', 0)) <= 19999
                    and target.get('TargetStr') == '127.0.0.1:22'
                    and not target.get('LocalProxy'))

        for tunnel in self.tunnels(client['Id']):
            if matches(tunnel):
                if not tunnel.get('Status', True):
                    raise RuntimeError('Existing SSH tunnel is disabled')
                return tunnel

        occupied = {int(t.get('Port', 0)) for t in self.tunnels()}
        ports = [p for p in range(19000, 20000) if p not in occupied]
        secrets.SystemRandom().shuffle(ports)
        deadline = time.monotonic() + 60
        for port in ports:
            if time.monotonic() > deadline:
                raise RuntimeError('SSH port allocation timed out')
            result = self.api('/index/add', {
                'client_id': client['Id'], 'node': client.get('Node', ''),
                'type': 'tcp', 'port': port, 'server_ip': '0.0.0.0',
                'target': '127.0.0.1:22', 'local_proxy': '0',
                'remark': hostname + '-ssh',
            })
            if result.get('status') != 1:
                # NPS checks the node's listener and port policy, including non-NPS processes.
                message = str(result.get('msg', '')).lower()
                if any(word in message for word in ('port', 'occupied', '端口')):
                    continue
                raise RuntimeError('NPS rejected SSH tunnel creation')
            tunnel = next((t for t in self.tunnels(client['Id'])
                           if matches(t) and int(t['Port']) == port), None)
            if tunnel is None:
                raise RuntimeError('SSH tunnel creation could not be verified')
            return tunnel
        raise RuntimeError('No available SSH port in 19000-19999')

    def register(self, device_id, hostname):
        if not re.fullmatch(r'[a-f0-9]{32,64}', device_id):
            raise ValueError('invalid device ID')
        if not hostname or len(hostname) > 253 or any(ord(c) < 32 for c in hostname):
            raise ValueError('invalid hostname')
        vkey = hmac.new(self.config['device_secret'].encode(), device_id.encode(), hashlib.sha256).hexdigest()[:32]
        with self.lock:
            def find():
                rows = self.api('/client/list', {'search': vkey, 'offset': 0, 'start': 0, 'limit': 100}).get('rows')
                if not isinstance(rows, list):
                    raise RuntimeError('NPS client list unavailable')
                return next((r for r in rows if r.get('VerifyKey') == vkey), None)

            client = find()
            created = False
            if client is None:
                result = self.api('/client/add', {
                    'vkey': vkey, 'remark': hostname,
                    'config_conn_allow': '1', 'crypt': '0', 'compress': '0',
                })
                if result.get('status') != 1:
                    raise RuntimeError('NPS rejected client creation')
                created = True
                client = find()
                if client is None:
                    raise RuntimeError('NPS client creation could not be verified')
            tunnel = self.ssh_tunnel(client, hostname)
            return {
                'status': 1, 'client_id': client['Id'], 'vkey': vkey,
                'server': self.config['server'], 'type': self.config.get('type', 'tcp'),
                'created': created,
                'tunnel_id': tunnel['Id'], 'ssh_port': int(tunnel['Port']),
                'ssh_host': self.config['server'].rsplit(':', 1)[0].strip('[]'),
                'ssh_target': '127.0.0.1:22',
            }


class Handler(http.server.BaseHTTPRequestHandler):
    def address_string(self):
        return 'local'

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if self.path != '/enroll/client':
            return self.reply(404, {'error': 'not found'})
        expected = 'Bearer ' + self.server.enrollment.config['token']
        if not hmac.compare_digest(self.headers.get('Authorization', ''), expected):
            return self.reply(401, {'error': 'invalid installation token'})
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 2048:
                return self.reply(400, {'error': 'invalid request size'})
            form = urllib.parse.parse_qs(self.rfile.read(length).decode(), strict_parsing=True)
            result = self.server.enrollment.register(form['device_id'][0], form.get('hostname', ['npc'])[0])
        except (ValueError, KeyError, UnicodeError):
            return self.reply(400, {'error': 'invalid device registration'})
        except Exception:
            # Do not log upstream URLs, management auth hashes, or client secrets.
            return self.reply(502, {'error': 'NPS API unavailable or client/SSH tunnel creation failed'})
        return self.reply(200, result)


class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


def main():
    config = json.loads(Path(sys.argv[1]).read_text())
    socket = config.get('socket', '/run/npc-enrollment/api.sock')
    Path(socket).unlink(missing_ok=True)
    with Server(socket, Handler) as server:
        server.enrollment = Enrollment(config)
        os.chmod(socket, 0o660)
        server.serve_forever()


if __name__ == '__main__':
    main()
