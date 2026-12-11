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

    def inject_push(self, commands):
        import shutil
        import shlex
        git_path = shutil.which('git', path=self.env['PATH'])
        assert git_path is not None
        real = shlex.quote(git_path)
        bin_dir = self.root / 'bin'
        bin_dir.mkdir()
        wrapper = bin_dir / 'git'
        counter = self.root / 'push-count'
        counter.write_text('0')
        wrapper.write_text(f'''#!/usr/bin/env bash
if [[ $1 == push ]]; then
  n=$(<"$PUSH_COUNT")
  n=$((n+1))
  printf '%s' "$n" > "$PUSH_COUNT"
  {commands}
fi
exec {real} "$@"
''')
        wrapper.chmod(0o700)
        self.env.update(PATH=f"{bin_dir}:{self.env['PATH']}", PUSH_COUNT=str(counter),
                        REAL_GIT=git_path, OTHER=str(self.other))
        return counter

    def test_push_landed_but_response_failed_stops(self):
        path = 'manifest/mail_claims/2026-12-11'
        self.commit(self.daily, path, 'run-one')
        counter = self.inject_push('"$REAL_GIT" "$@" && exit 1; exit 2')
        result = self.run_command(self.daily, 'bash', str(SCRIPT), REF, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('may have succeeded', result.stderr)
        self.assertEqual(counter.read_text(), '1')
        self.assertEqual(self.remote_file(path), 'run-one')

    def test_second_race_stops_after_one_retry(self):
        path = 'manifest/mail_claims/2026-12-11'
        price = 'data/day_with_price.csv'
        self.commit(self.daily, path, 'run-one')
        self.commit(self.other, price, 'initial-price')
        self.git(self.other, 'push')
        self.commit(self.other, price, 'later-price')
        counter = self.inject_push('if [[ $n == 2 ]]; then "$REAL_GIT" -C "$OTHER" push || exit 3; fi')
        result = self.run_command(self.daily, 'bash', str(SCRIPT), REF, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(counter.read_text(), '2')
        self.assertEqual(self.remote_file(price), 'later-price')
        absent = self.run_command(self.remote, 'git', 'cat-file', '-e', f'main:{path}', check=False)
        self.assertNotEqual(absent.returncode, 0)

    def test_competing_claim_stops_without_overwriting(self):
        path = 'manifest/mail_claims/2026-12-11'
        self.commit(self.daily, path, 'run-one')
        self.commit(self.other, path, 'run-two')
        self.git(self.other, 'push')
        result = self.run_command(self.daily, 'bash', str(SCRIPT), REF, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('refusing to retry publication', result.stderr)
        self.assertEqual(self.remote_file(path), 'run-two')
