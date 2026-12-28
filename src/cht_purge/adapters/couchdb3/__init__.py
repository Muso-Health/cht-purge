"""Adapters for CouchDB 3.x. Another CouchDB major version gets its own package."""

from .cluster_health import CouchDB3ClusterHealth
from .document_store import CouchDB3DocumentStore, FetchMethod, PresenceCheckMode
from .index_monitor import CouchDB3IndexMonitor
from .index_updater import CouchDB3IndexUpdater

__all__ = [
    "CouchDB3ClusterHealth",
    "CouchDB3DocumentStore",
    "CouchDB3IndexMonitor",
    "CouchDB3IndexUpdater",
    "FetchMethod",
    "PresenceCheckMode",
]
