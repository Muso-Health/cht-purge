from __future__ import annotations

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.json_values import as_int, as_list, as_object, as_str, field, optional_int
from cht_purge.adapters.parallel import probe_pool
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.health import ClusterHealth, IndexerTask, NodeHealth

from .document_store import segment


class CouchDB3ClusterHealth:
    """Membership, per-node system state and running indexer tasks."""

    def __init__(self, http: JsonHttp) -> None:
        self._http = http

    def cluster_health(self) -> ClusterHealth:
        membership = as_object(self._http.get("/_membership").body, "_membership")
        all_nodes = self._names(field(membership, "all_nodes", "_membership"))
        cluster_nodes = self._names(field(membership, "cluster_nodes", "_membership"))
        known = tuple(dict.fromkeys(all_nodes + cluster_nodes))
        with probe_pool(len(known) + 1) as pool:
            tasks = pool.submit(self._indexer_tasks)
            nodes = tuple(pool.map(self._node, known))
            return ClusterHealth(
                cluster_nodes=cluster_nodes,
                all_nodes=all_nodes,
                nodes=nodes,
                indexer_tasks=tasks.result(),
            )

    @staticmethod
    def _names(value: object) -> tuple[str, ...]:
        return tuple(as_str(name, "_membership node") for name in as_list(value, "_membership"))

    def _node(self, name: str) -> NodeHealth:
        try:
            system = as_object(
                self._http.get(f"/_node/{segment(name)}/_system").body, f"{name} _system"
            )
        except UnexpectedResponseError:
            return NodeHealth(name, False, None, None, None)
        memory = system.get("memory")
        return NodeHealth(
            name=name,
            reachable=True,
            run_queue=optional_int(system, "run_queue"),
            process_count=optional_int(system, "process_count"),
            memory_processes_bytes=optional_int(memory, "processes")
            if isinstance(memory, dict)
            else None,
        )

    def _indexer_tasks(self) -> tuple[IndexerTask, ...]:
        tasks: list[IndexerTask] = []
        for item in as_list(self._http.get("/_active_tasks").body, "_active_tasks"):
            task = as_object(item, "_active_tasks entry")
            if "design_document" not in task or "total_changes" not in task:
                continue
            tasks.append(
                IndexerTask(
                    database=as_str(field(task, "database", "task"), "task database"),
                    design_document=as_str(task["design_document"], "task design_document"),
                    progress=optional_int(task, "progress"),
                    changes_done=optional_int(task, "changes_done") or 0,
                    total_changes=as_int(task["total_changes"], "task total_changes"),
                )
            )
        return tuple(tasks)
