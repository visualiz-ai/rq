"""RQ on a cluster-protocol client (``redis.RedisCluster``).

These tests need a cluster-mode server and run only when ``RQ_CLUSTER_URL`` names
one (``redis://host:6379/0``), with ``RQ_KEY_PREFIX`` set to a hash tag such as
``{rq}`` so that every key maps to one slot: on a cluster, RQ's multi-key
transactions are legal only then. The ordinary suite runs against a standalone
server and never sees these.
"""

import os
import unittest

import pytest
from redis.cluster import RedisCluster

from rq import Queue, Worker
from rq.connections import get_connection_kwargs, is_cluster_connection, parse_connection, rebuild_connection
from rq.defaults import RQ_KEY_PREFIX
from rq.scheduler import RQScheduler
from rq.utils import get_version
from rq.worker_pool import WorkerPool
from tests.fixtures import say_hello

CLUSTER_URL = os.environ.get('RQ_CLUSTER_URL')


class TransactionalCluster(RedisCluster):
    """A cluster client whose pipelines are transactions, as RQ's bare ``pipeline()`` calls assume."""

    def pipeline(self, transaction=True, shard_hint=None):
        return super().pipeline(transaction=transaction, shard_hint=shard_hint)


@pytest.mark.skipif(not CLUSTER_URL, reason='RQ_CLUSTER_URL names no cluster-mode server')
@pytest.mark.skipif('{' not in RQ_KEY_PREFIX, reason='RQ_KEY_PREFIX carries no hash tag')
class TestClusterConnection(unittest.TestCase):
    def setUp(self):
        self.connection = TransactionalCluster.from_url(CLUSTER_URL, socket_timeout=30)
        self.queue = Queue('cluster-test', connection=self.connection)
        self.queue.empty()

    def tearDown(self):
        self.queue.empty()
        self.connection.close()

    def test_is_recognised_as_a_cluster_client(self):
        self.assertTrue(is_cluster_connection(self.connection))
        kwargs = get_connection_kwargs(self.connection)
        self.assertEqual(kwargs['socket_timeout'], 30)

    def test_parse_and_rebuild(self):
        connection_class, pool_class, kwargs = parse_connection(self.connection)
        self.assertIs(connection_class, TransactionalCluster)
        self.assertIsNone(pool_class)
        self.assertTrue(kwargs['startup_nodes'])

        rebuilt = rebuild_connection(connection_class, pool_class, kwargs)
        try:
            self.assertTrue(rebuilt.ping())
            self.assertIsInstance(rebuilt, TransactionalCluster)
        finally:
            rebuilt.close()

    def test_get_version_reads_the_single_shard(self):
        version = get_version(self.connection)
        self.assertEqual(len(version), 3)
        self.assertGreaterEqual(version[0], 7)

    def test_worker_constructs_and_runs_a_job(self):
        job = self.queue.enqueue(say_hello)
        worker = Worker([self.queue], connection=self.connection)
        self.assertTrue(worker.work(burst=True, with_scheduler=False))
        self.assertTrue(job.is_finished)

    def test_scheduler_rebuilds_its_connection(self):
        scheduler = RQScheduler([self.queue], connection=self.connection, interval=1)
        self.assertTrue(scheduler.connection.ping())
        scheduler.prepare_registries([self.queue.name])
        self.assertEqual(len(scheduler._scheduled_job_registries), 1)

    def test_worker_pool_describes_the_connection(self):
        pool = WorkerPool([self.queue.name], connection=self.connection, num_workers=1)
        self.assertIsNone(pool._pool_class)
        self.assertIs(pool._connection_class, TransactionalCluster)

    def test_every_key_shares_one_slot(self):
        job = self.queue.enqueue(say_hello)
        worker = Worker([self.queue], connection=self.connection)
        worker.work(burst=True, with_scheduler=False)
        keys = list(self.connection.scan_iter(match=f'{RQ_KEY_PREFIX}:*', count=500))
        self.assertTrue(keys)
        slots = {self.connection.keyslot(key) for key in keys}
        self.assertEqual(len(slots), 1, sorted(keys)[:10])
        self.assertIn(job.key.encode(), keys)
