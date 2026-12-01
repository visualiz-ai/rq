import types

from redis import Connection as RedisConnection
from redis import ConnectionPool, Redis


class NoRedisConnectionException(Exception):
    pass


# redis-py >= 8 may add RESP3 maintenance-notification handlers and derived
# connection metadata to connection_kwargs. Those values describe the current
# pool's internal state, and some contain locks, so RQ drops them before
# rebuilding a Redis connection in another process.
REDIS_RUNTIME_CONNECTION_KWARGS = (
    'maint_notifications_config',
    'maint_notifications_pool_handler',
    'himport_registry',
    'event_dispatcher',
    'orig_host_address',
    'orig_socket_timeout',
    'orig_socket_connect_timeout',
)


def is_cluster_connection(connection: Redis) -> bool:
    """Whether ``connection`` is a cluster client (``redis.RedisCluster`` or a subclass).

    A cluster client keeps a pool per node behind a ``nodes_manager`` and has no
    ``connection_pool`` of its own, so everything that rebuilds a connection in
    another process (the scheduler, the worker pool) goes through `rebuild_connection`.
    """
    return not hasattr(connection, 'connection_pool') and hasattr(connection, 'nodes_manager')


# A cluster client's node-connection kwargs also carry what the client itself adds for its nodes:
# the database it selects (0, the only one a cluster has; the constructor refuses the argument),
# its own bound ``on_connect`` and its maintenance-notification handler. A rebuilt client adds
# its own, so these never cross a process boundary.
CLUSTER_RUNTIME_CONNECTION_KWARGS = (
    'db',
    'redis_connect_func',
    'cluster_maint_notifications_handler',
    'oss_cluster_maint_notifications_handler',
)


def _strip_runtime_kwargs(kwargs: dict, extra: tuple = ()) -> dict:
    for key in (*REDIS_RUNTIME_CONNECTION_KWARGS, *extra):
        kwargs.pop(key, None)
    # redis-py marks unset kwargs (e.g. socket_keepalive_options) with a sentinel object() that it
    # recognizes by identity. Pickling/repr across the process boundary creates a new object(), so
    # the child treats it as a real value and breaks; drop it so the child re-applies its default.
    # A bound method belongs to the client instance that is being left behind, for the same reason.
    return {
        key: value
        for key, value in kwargs.items()
        if type(value) is not object and not isinstance(value, types.MethodType)
    }


def get_connection_kwargs(connection: Redis) -> dict:
    """Return pool kwargs suitable for rebuilding this Redis connection in a child process."""
    if is_cluster_connection(connection):
        return _strip_runtime_kwargs(
            connection.nodes_manager.connection_kwargs.copy(), CLUSTER_RUNTIME_CONNECTION_KWARGS
        )
    kwargs = connection.connection_pool.connection_kwargs.copy()
    for key in REDIS_RUNTIME_CONNECTION_KWARGS:
        kwargs.pop(key, None)
    # redis-py marks unset kwargs (e.g. socket_keepalive_options) with a sentinel object() that it
    # recognizes by identity. Pickling/repr across the process boundary creates a new object(), so
    # the child treats it as a real value and breaks; drop it so the child re-applies its default.
    return {key: value for key, value in kwargs.items() if type(value) is not object}


def parse_connection(connection: Redis) -> tuple[type[Redis], type[RedisConnection] | None, dict]:
    """Describe ``connection`` so `rebuild_connection` can make another one in a child process.

    For a plain client: its class, its pool's connection class and the pool kwargs. For a
    cluster client: its class, ``None`` (no pool), and the node-connection kwargs plus the
    ``startup_nodes`` to discover the cluster from again.
    """
    connection_pool_kwargs = get_connection_kwargs(connection)
    if is_cluster_connection(connection):
        connection_pool_kwargs['startup_nodes'] = [
            (node.host, node.port) for node in connection.nodes_manager.startup_nodes.values()
        ]
        return connection.__class__, None, connection_pool_kwargs
    connection_pool_class = connection.connection_pool.connection_class

    return connection.__class__, connection_pool_class, connection_pool_kwargs


def rebuild_connection(
    connection_class: type[Redis], connection_pool_class: type[RedisConnection] | None, connection_pool_kwargs: dict
) -> Redis:
    """Make a fresh connection from what `parse_connection` returned.

    Called in the process that will use it (a forked scheduler or pool worker), never
    with a connection object that crossed the fork.
    """
    if connection_pool_class is None:
        from redis.cluster import ClusterNode

        kwargs = dict(connection_pool_kwargs)
        startup_nodes = [ClusterNode(host, port) for host, port in kwargs.pop('startup_nodes')]
        return connection_class(startup_nodes=startup_nodes, **kwargs)
    return connection_class(
        connection_pool=ConnectionPool(connection_class=connection_pool_class, **connection_pool_kwargs)
    )


def pipeline_in_explicit_transaction(pipeline) -> bool:
    """Whether ``pipeline`` has already opened its MULTI block.

    RQ watches keys and then opens the block itself when nobody has; a plain client's
    pipeline says so through ``explicit_transaction``, redis-py's cluster pipeline keeps
    it on its execution strategy (``transaction=True`` selects the one that has it).
    """
    if hasattr(pipeline, 'explicit_transaction'):
        return bool(pipeline.explicit_transaction)
    strategy = getattr(pipeline, '_execution_strategy', None)
    return bool(getattr(strategy, '_explicit_transaction', False))
