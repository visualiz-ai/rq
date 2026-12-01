"""Tests for RQ_KEY_PREFIX environment variable support (backported from upstream #2438 and #2520)."""

import os
import subprocess
import sys
from unittest.mock import patch

from rq import Queue
from rq.cron_scheduler_registry import get_registry_key
from rq.defaults import RQ_KEY_PREFIX
from rq.results import Result
from rq.worker_registration import REDIS_WORKER_KEYS, WORKERS_BY_QUEUE_KEY
from tests import RQTestCase


class TestKeyPrefix(RQTestCase):
    def test_default_prefix_is_rq(self):
        self.assertEqual(RQ_KEY_PREFIX, 'rq')

    def test_worker_registration_constants_use_default_prefix(self):
        self.assertEqual(REDIS_WORKER_KEYS, 'rq:workers')
        self.assertEqual(WORKERS_BY_QUEUE_KEY, 'rq:workers:%s')

    def test_results_key_uses_prefix(self):
        with patch('rq.results.RQ_KEY_PREFIX', 'myapp'):
            self.assertEqual(Result.get_key('abc123'), 'myapp:results:abc123')

    def test_queue_registry_cleaning_key_uses_prefix(self):
        q = Queue('default', connection=self.connection)
        with patch('rq.queue.RQ_KEY_PREFIX', 'myapp'):
            self.assertEqual(q.registry_cleaning_key, 'myapp:clean_registries:default')

    def test_cron_scheduler_registry_key_uses_prefix(self):
        with patch('rq.cron_scheduler_registry.RQ_KEY_PREFIX', 'myapp'):
            self.assertEqual(get_registry_key(), 'myapp:cron_schedulers')

    def test_hash_tag_prefix_builds_keys(self):
        """A Redis Cluster hash tag prefix like `{rq}` must not be read as a format placeholder."""
        script = (
            'from redis import Redis\n'
            'from rq import Queue\n'
            'from rq.executions import ExecutionRegistry\n'
            'from rq.job import Job\n'
            'from rq.registry import FailedJobRegistry, StartedJobRegistry\n'
            'from rq.scheduler import SCHEDULER_LOCKING_KEY_TEMPLATE\n'
            'from rq.worker_registration import REDIS_WORKER_KEYS\n'
            'print(Queue("default", connection=Redis()).key)\n'
            'print(Job.key_for("j1"))\n'
            'print(StartedJobRegistry("default", connection=None).key)\n'
            'print(FailedJobRegistry("default", connection=None).key)\n'
            'print(ExecutionRegistry("job1", connection=None).key)\n'
            'print(SCHEDULER_LOCKING_KEY_TEMPLATE % "default")\n'
            'print(REDIS_WORKER_KEYS)\n'
        )
        env = {**os.environ, 'RQ_KEY_PREFIX': '{rq}'}
        output = subprocess.run([sys.executable, '-c', script], env=env, capture_output=True, text=True, check=True)
        self.assertEqual(
            output.stdout.splitlines(),
            [
                '{rq}:queue:default',
                '{rq}:job:j1',
                '{rq}:wip:default',
                '{rq}:failed:default',
                '{rq}:executions:job1',
                '{rq}:scheduler-lock:default',
                '{rq}:workers',
            ],
        )

    def test_invalid_prefix_is_refused_at_import(self):
        env = {**os.environ, 'RQ_KEY_PREFIX': 'bad prefix'}
        output = subprocess.run([sys.executable, '-c', 'import rq.defaults'], env=env, capture_output=True, text=True)
        self.assertNotEqual(output.returncode, 0)
        self.assertIn('Invalid RQ_KEY_PREFIX', output.stderr)

    def test_no_literal_prefix_remains_in_the_package(self):
        """Every key derives from the one constant: a literal `rq:` would escape the prefix."""
        import pathlib

        import rq

        package = pathlib.Path(rq.__file__).parent
        offenders = [
            str(path.relative_to(package))
            for path in package.rglob('*.py')
            if "'rq:" in path.read_text() or '"rq:' in path.read_text()
        ]
        self.assertEqual(offenders, [])
