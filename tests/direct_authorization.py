import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request
import uuid


class DirectAuthorization(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1]
        self.binary = root / 'target/debug/omni-code-bridge'
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        if any((path / '.env').exists() for path in (root, self.home, *self.home.parents)):
            self.fail('Use a clean checkout and temporary directory without dotenv overrides')
        self.environment = dict(HOME=str(self.home), OMNI_CODE_HOME=str(self.home / 'data'),
                                OMNI_CODE_BIND_IP='127.0.0.1', PATH=os.environ['PATH'])
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
        self.origin = f'http://127.0.0.1:{port}'
        self.client = uuid.uuid4().hex
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        server = subprocess.Popen([self.binary, 'serve', '--port', str(port)], cwd=self.home,
                                  env=self.environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(server.wait, 5)
        self.addCleanup(server.kill)
        for attempt in range(100):
            self.assertIsNone(server.poll(), 'isolated Bridge exited during startup')
            try:
                if self.call('/health')[1].get('service') == 'omni-code-bridge':
                    return
            except urllib.error.URLError:
                time.sleep(0.1)
        self.fail('isolated Bridge did not become ready')

    def call(self, path, method='GET', body=None, token=None, owner=None):
        headers = {'Content-Type': 'application/json', 'x-omni-code-client-id': self.client}
        if token:
            headers['Authorization'] = 'Bearer ' + token
        if owner:
            headers['x-omni-relay-owner'] = owner
        request = urllib.request.Request(self.origin + path, method=method, headers=headers,
                                         data=json.dumps(body).encode() if body else None)
        try:
            with self.http.open(request, timeout=3) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as error:
            error.close()
            return error.code, {}

    def cli(self, *arguments, success=True):
        result = subprocess.run([self.binary, 'client-auth', *arguments], cwd=self.home,
                                env=self.environment, capture_output=True, timeout=5)
        self.assertEqual(result.returncode == 0, success)
        return result.stdout

    def submit(self):
        status, payload = self.call('/client-auth/requests', 'POST', {'client_id': self.client, 'device_name': 'Test phone'})
        self.assertEqual(status, 201)
        self.assertEqual(payload['data']['status'], 'pending')
        return payload['data']['request_id']

    def test_terminal_requests_and_independent_grant(self):
        path = '/client-auth/requests/'
        rejected = self.submit()
        self.cli('reject', '--request-id', rejected)
        withdrawn = self.submit()
        self.assertEqual(self.call(path + withdrawn, 'DELETE')[1]['data']['status'], 'withdrawn')
        fresh = self.submit()
        self.assertEqual(len({rejected, withdrawn, fresh}), 3)
        for previous, expected in [(rejected, 'rejected'), (withdrawn, 'withdrawn')]:
            self.cli('approve', '--request-id', previous, success=False)
            self.assertEqual(self.call(path + previous)[1]['data']['status'], expected)
        self.assertEqual([row['request_id'] for row in json.loads(self.cli('list', '--pending', '--json'))], [fresh])
        self.assertEqual(self.call('/projects')[0], 403)
        approval = self.cli('approve', '--request-id', fresh)
        token = self.call(path + fresh)[1]['data']['token']
        self.assertTrue(token and token.encode() not in approval + self.cli('list') + self.cli('list', '--json'))
        self.assertEqual(self.call('/projects', token=token)[0], 200)
        self.assertEqual(self.call('/relay/status', token=token)[0], 403)
        self.assertEqual(self.call('/relay/disable', 'POST', {}, token=token)[0], 403)
        owner = next((self.home / 'data').glob('relay-owner-*.key')).read_text()
        self.assertEqual(self.call('/relay/status', token=token, owner=owner)[0], 200)
        for action, expected in [('disable', 403), ('enable', 200), ('remove', 403)]:
            self.cli('grant', action, '--request-id', fresh)
            self.assertEqual(self.call('/projects', token=token)[0], expected)
        replacement = self.submit()
        self.assertNotEqual(replacement, fresh)
        self.assertEqual(self.call(path + replacement)[1]['data']['status'], 'pending')
        self.assertEqual(self.call('/projects', token=token)[0], 403)
        self.cli('approve', '--request-id', replacement)
        replacement_token = self.call(path + replacement)[1]['data']['token']
        self.assertNotEqual(token, replacement_token)
        self.assertEqual(self.call('/projects', token=replacement_token)[0], 200)
        self.assertEqual(self.call('/projects', token=token)[0], 403)


if __name__ == '__main__':
    unittest.main()
