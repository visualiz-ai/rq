# visualiz-ai/rq

RQ 2.10.0 (`v2.10`) plus two changes, for running RQ on a cluster-mode engine
(ElastiCache Serverless for Valkey, which admits only cluster-protocol clients).
Pinned by `visualiz-ai/claimsagent-web` through `[tool.uv.sources]`; refreshed
there with `uv lock --upgrade-package rq`.

1. **`RQ_KEY_PREFIX`** (backport of upstream #2438 and #2520, released in RQ
   3.0): every key RQ writes derives from `rq.defaults.RQ_KEY_PREFIX`, read from
   the environment before `rq` is imported (default `rq`, so nothing changes for
   anyone who does not set it). A hash tag such as `{rq}` puts every key in one
   hash slot, which is what makes RQ's transactions, `WATCH`es, multi-queue
   `BLPOP`s and scripts legal on a cluster.
2. **Cluster connections** (ours, offered upstream), plus upstream master's
   `himport_registry` entry in `REDIS_RUNTIME_CONNECTION_KWARGS` (redis-py 8.1
   adds that pool-level kwarg, which a rebuilt plain client refuses): `rq.connections` describes
   and rebuilds a `redis.RedisCluster` as well as a `redis.Redis`, so the
   scheduler process and the worker pool work with one; the worker leaves a
   cluster client's socket timeout as constructed; `get_version` reads a
   per-node `INFO` mapping. Every `pipeline()` RQ opens asks for `transaction=True` (redis-py's
   cluster pipeline is non-transactional unless asked; plain clients default
   to transactions anyway), and the MULTI check goes through
   `connections.pipeline_in_explicit_transaction`, which knows both pipelines.

Tests: the ordinary suite runs against a standalone server (`localhost:6379`,
databases 4 to 16); `tests/test_cluster_connection.py` runs only with
`RQ_CLUSTER_URL=redis://<cluster-mode host>:6379/0` and `RQ_KEY_PREFIX={rq}`.
