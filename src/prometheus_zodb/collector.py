from typing import Generator

from prometheus_client import CollectorRegistry, REGISTRY
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from ZODB import DB
from ZODB.Connection import Connection


class CumulativeActivityMonitor:
    """ZODB activity monitor that accumulates totals since instantiation.

    Unlike the built-in :class:`ZODB.ActivityMonitor.ActivityMonitor`, this
    monitor keeps a simple running total instead of a fixed-length sliding
    window.  This makes it suitable for use with Prometheus, which expects
    cumulative counters (monotonically increasing since process start).

    ZODB calls :meth:`closedConnection` each time a connection is closed.
    No other interface is required.

    Usage::

        from prometheus_zodb import CumulativeActivityMonitor

        db.setActivityMonitor(CumulativeActivityMonitor())
    """

    def __init__(self) -> None:
        self.loads: int = 0
        self.stores: int = 0
        self.connections: int = 0

    def closedConnection(self, conn: Connection) -> None:
        loads, stores = conn.getTransferCounts(clear=True)
        self.loads += loads
        self.stores += stores
        self.connections += 1


class ZODBCollector:
    """Prometheus collector for ZODB database metrics.

    Collects connection pool depth, per-connection object cache sizes, and
    optionally cumulative activity counters (loads, stores, connections).

    Works with any ZODB storage backend (FileStorage, RelStorage,
    MemoryStorage, etc.).

    `name` labels every metric this collector produces. It's required, with
    no default: more than one `DB` can legitimately share one
    `CollectorRegistry` (e.g. a process that opens several ZODB databases),
    and without a distinguishing label their identically-named metrics would
    silently collide - two collectors each add one unlabeled sample to the
    same family, which a `CollectorRegistry` doesn't catch at registration
    time (no two collector *instances* declare the same metric name+label
    combination in advance), only at scrape time, where it surfaces as
    corrupt/duplicate output rather than an error. A required label closes
    that gap by construction instead of leaving it to every caller to avoid.

    Activity metrics
    ----------------
    By default (``install_activity_monitor=True``), a
    :class:`CumulativeActivityMonitor` is installed on the database if no
    activity monitor is already set.  This produces three Prometheus counters:
    ``zodb_loads_total``, ``zodb_stores_total``, and
    ``zodb_connections_total``.

    Pass ``install_activity_monitor=False`` to disable this behaviour, or
    install your own monitor before creating the collector.

    Usage::

        from prometheus_zodb import ZODBCollector

        # Register on the default global registry (installs activity monitor)
        ZODBCollector(db, name="main")

        # Use a custom registry
        ZODBCollector(db, name="main", registry=my_registry)

        # Skip auto-registration
        collector = ZODBCollector(db, name="main", registry=None)
        my_registry.register(collector)

        # Opt out of activity monitor installation
        ZODBCollector(db, name="main", install_activity_monitor=False)
    """

    def __init__(
        self,
        db: DB,
        name: str,
        registry: CollectorRegistry | None = REGISTRY,
        install_activity_monitor: bool = True,
    ):
        self._db = db
        self._name = name
        if install_activity_monitor and db.getActivityMonitor() is None:
            db.setActivityMonitor(CumulativeActivityMonitor())
        if registry is not None:
            registry.register(self)

    def collect(self) -> Generator:
        pool_count = GaugeMetricFamily(
            "zodb_connection_pool_count",
            "Current number of open connections in the ZODB connection pool",
            labels=["name"],
        )
        pool_size = GaugeMetricFamily(
            "zodb_connection_pool_size",
            "Maximum number of connections in the ZODB connection pool (pool size)",
            labels=["name"],
        )
        pool_available = GaugeMetricFamily(
            "zodb_connection_pool_available",
            "Number of available connection slots in the ZODB connection pool",
            labels=["name"],
        )
        cache_size = GaugeMetricFamily(
            "zodb_cache_size",
            "Total number of objects across all ZODB connection caches",
            labels=["name"],
        )
        cache_non_ghost_count = GaugeMetricFamily(
            "zodb_cache_non_ghost_count",
            "Total number of non-ghost (fully loaded) objects across all ZODB connection caches",
            labels=["name"],
        )

        connections: list[Connection] = list(self._db.pool)
        pool_count_value = len(connections)
        pool_size_value = self._db.getPoolSize()

        pool_count.add_metric([self._name], float(pool_count_value))
        pool_size.add_metric([self._name], float(pool_size_value))
        pool_available.add_metric(
            [self._name],
            float(
                pool_size_value -
                pool_count_value))
        cache_size.add_metric(
            [self._name], float(sum(len(conn._cache) for conn in connections))
        )
        cache_non_ghost_count.add_metric([self._name], float(
            sum(conn._cache.cache_non_ghost_count for conn in connections)))

        yield pool_count
        yield pool_size
        yield pool_available
        yield cache_size
        yield cache_non_ghost_count

        monitor = self._db.getActivityMonitor()
        if isinstance(monitor, CumulativeActivityMonitor):
            loads = CounterMetricFamily(
                "zodb_loads",
                "Cumulative number of object loads since process start",
                labels=["name"],
            )
            stores = CounterMetricFamily(
                "zodb_stores",
                "Cumulative number of object stores since process start",
                labels=["name"],
            )
            connections_total = CounterMetricFamily(
                "zodb_connections",
                "Cumulative number of ZODB connections closed since process start",
                labels=["name"],
            )
            loads.add_metric([self._name], float(monitor.loads))
            stores.add_metric([self._name], float(monitor.stores))
            connections_total.add_metric([self._name], float(monitor.connections))
            yield loads
            yield stores
            yield connections_total

        # Configuration gauges
        yield from self._collect_config_metrics()

    def _collect_config_metrics(self) -> Generator:
        cache_size_limit = GaugeMetricFamily(
            "zodb_cache_size_limit",
            "Configured maximum number of non-ghost objects per ZODB connection cache",
            labels=["name"],
        )
        cache_size_bytes_limit = GaugeMetricFamily(
            "zodb_cache_size_bytes_limit",
            "Configured maximum bytes per ZODB connection cache (0 means unlimited)",
            labels=["name"],
        )
        historical_pool_count = GaugeMetricFamily(
            "zodb_historical_connection_pool_count",
            "Current number of open historical (read-only point-in-time) connections",
            labels=["name"],
        )
        historical_pool_size = GaugeMetricFamily(
            "zodb_historical_connection_pool_size",
            "Maximum number of historical connections in the pool",
            labels=["name"],
        )
        historical_cache_size_limit = GaugeMetricFamily(
            "zodb_historical_cache_size_limit",
            "Configured maximum number of non-ghost objects per historical connection cache",
            labels=["name"],
        )
        db_size_bytes = GaugeMetricFamily(
            "zodb_db_size_bytes",
            "Approximate size of the ZODB storage in bytes",
            labels=["name"],
        )

        cache_size_limit.add_metric([self._name], float(self._db.getCacheSize()))
        cache_size_bytes_limit.add_metric(
            [self._name], float(self._db.getCacheSizeBytes()))
        historical_pool_count.add_metric(
            [self._name], float(len(list(self._db.historical_pool)))
        )
        historical_pool_size.add_metric(
            [self._name], float(self._db.getHistoricalPoolSize())
        )
        historical_cache_size_limit.add_metric(
            [self._name], float(self._db.getHistoricalCacheSize())
        )

        yield cache_size_limit
        yield cache_size_bytes_limit
        yield historical_pool_count
        yield historical_pool_size
        yield historical_cache_size_limit

        try:
            db_size_bytes.add_metric([self._name], float(self._db.getSize()))
            yield db_size_bytes
        except Exception:  # noqa: BLE001 — some storages may not implement getSize()
            pass
