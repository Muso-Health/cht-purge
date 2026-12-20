from __future__ import annotations

from cht_purge.adapters.http import JsonHttp
from cht_purge.adapters.json_values import as_list, as_object, as_str, field, optional_int
from cht_purge.adapters.parallel import probe_pool
from cht_purge.application.ports import UnexpectedResponseError
from cht_purge.domain.health import ActiveTask, ClusterHealth, NodeHealth

from .document_store import segment


class CouchDB3ClusterHealth:
    """Membership, per-node system state and active tasks."""

    def __init__(self, http: JsonHttp) -> None:
        self._http = http

    def cluster_health(self) -> ClusterHealth:
        membership = as_object(self._http.get("/_membership").body, "_membership")
        all_nodes = self._names(field(membership, "all_nodes", "_membership"))
        cluster_nodes = self._names(field(membership, "cluster_nodes", "_membership"))
        known = tuple(dict.fromkeys(all_nodes + cluster_nodes))
        with probe_pool(len(known) + 1) as pool:
            tasks = pool.submit(self._active_tasks)
            nodes = tuple(pool.map(self._node, known))
            return ClusterHealth(
                cluster_nodes=cluster_nodes,
                all_nodes=all_nodes,
                nodes=nodes,
                active_tasks=tasks.result(),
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

    def _active_tasks(self) -> tuple[ActiveTask, ...]:
        """Every task, of any type, read leniently: an odd field is dropped, never fatal."""
        return tuple(
            _task(as_object(item, "_active_tasks entry"))
            for item in as_list(self._http.get("/_active_tasks").body, "_active_tasks")
        )


def _text(task: dict[str, object], key: str) -> str | None:
    value = task.get(key)
    return value if isinstance(value, str) else None


def _task(task: dict[str, object]) -> ActiveTask:
    source, target = _text(task, "source"), _text(task, "target")
    detail = f"source {source} -> target {target}" if source and target else None
    return ActiveTask(
        type=_text(task, "type") or "unknown",
        database=_text(task, "database"),
        design_document=_text(task, "design_document"),
        index=_text(task, "index"),
        phase=_text(task, "phase"),
        progress=optional_int(task, "progress"),
        changes_done=optional_int(task, "changes_done"),
        total_changes=optional_int(task, "total_changes"),
        node=_text(task, "node"),
        detail=detail,
    )
