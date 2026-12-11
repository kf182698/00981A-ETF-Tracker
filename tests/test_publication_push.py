"""Exercise the Actions publication script with two writers and a local Git remote."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/push_00981a_publication.sh'
REF = 'refs/heads/main'


class PublicationPushTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.remote = self.root / 'remote.git'
        self.daily = self.root / 'daily'
        self.other = self.root / 'other'
        self.env = {'PATH': os.environ['PATH'], 'HOME': str(self.root),
                    'GIT_AUTHOR_NAME': 'Test', 'GIT_AUTHOR_EMAIL': 'test@localhost',
                    'GIT_COMMITTER_NAME': 'Test', 'GIT_COMMITTER_EMAIL': 'test@localhost',
                    'GIT_CONFIG_NOSYSTEM': '1', 'GIT_ALLOW_PROTOCOL': 'file'}
        self.git(self.root, 'init', '--bare', '--initial-branch=main', str(self.remote))
        self.git(self.root, 'clone', str(self.remote), str(self.daily))
        self.git(self.daily, 'commit', '--allow-empty', '-m', 'baseline')
        self.git(self.daily, 'push', 'origin', 'HEAD:main')
        self.git(self.root, 'clone', str(self.remote), str(self.other))

    def run_command(self, cwd, *args, check=True):
        return subprocess.run(args, cwd=cwd, env=self.env, check=check,
                              text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def git(self, cwd, *args):
        return self.run_command(cwd, 'git', *args).stdout.strip()

    def commit(self, cwd, path, value):
        target = cwd / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(value)
        self.git(cwd, 'add', path)
        self.git(cwd, 'commit', '-m', value)

    def remote_file(self, path):
        return self.git(self.remote, 'show', f'main:{path}')

    def test_price_writer_does_not_block_snapshot_or_claim(self):
        for path in ('manifest/verified_snapshot.json', 'manifest/mail_claims/2026-12-11'):
            with self.subTest(path=path):
                self.git(self.other, 'pull', '--ff-only')
                self.commit(self.daily, path, path)
                self.commit(self.other, 'data/2026-12-11_with_price.csv', path)
                self.git(self.other, 'push')
                result = self.run_command(self.daily, 'bash', str(SCRIPT), REF, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.remote_file(path), path)
                self.assertEqual(self.remote_file('data/2026-12-11_with_price.csv'), path)

    def test_competing_claim_stops_without_overwriting(self):
        path = 'manifest/mail_claims/2026-12-11'
        self.commit(self.daily, path, 'run-one')
        self.commit(self.other, path, 'run-two')
        self.git(self.other, 'push')
        result = self.run_command(self.daily, 'bash', str(SCRIPT), REF, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('refusing to retry publication', result.stderr)
        self.assertEqual(self.remote_file(path), 'run-two')
