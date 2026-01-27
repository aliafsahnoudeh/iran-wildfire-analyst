"""Lightweight async DAG executor with retries, timeouts, and concurrency."""

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Coroutine, Optional

from .logger import get_logger

logger = get_logger()


class NodeStatus(str, Enum):
    """Status of a DAG node."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


@dataclass
class NodeResult:
    """Result of executing a DAG node."""

    node_id: str
    status: NodeStatus
    output: Any = None
    error: Optional[Exception] = None
    duration_seconds: float = 0.0
    attempts: int = 0


@dataclass
class DAGNode:
    """A node in the DAG representing an agent/task."""

    node_id: str
    func: Callable[..., Coroutine[Any, Any, Any]]
    dependencies: list[str] = field(default_factory=list)
    timeout_seconds: float = 30.0
    max_retries: int = 2
    retry_backoff_base: float = 2.0
    required: bool = True  # If False, failure won't stop DAG


@dataclass
class DAGContext:
    """Shared context passed between nodes."""

    run_id: str
    results: dict[str, NodeResult] = field(default_factory=dict)
    shared_data: dict[str, Any] = field(default_factory=dict)


class DAGExecutor:
    """Async DAG executor with retries and concurrency."""

    def __init__(
        self,
        nodes: list[DAGNode],
        run_id: Optional[str] = None,
        initial_shared_data: Optional[dict] = None,
    ):
        self.nodes = {n.node_id: n for n in nodes}
        self.run_id = run_id or str(uuid.uuid4())
        self.initial_shared_data = initial_shared_data or {}
        self._validate_dag()

    def _validate_dag(self):
        """Validate DAG structure (no cycles, valid dependencies)."""
        # Check all dependencies exist
        for node in self.nodes.values():
            for dep in node.dependencies:
                if dep not in self.nodes:
                    raise ValueError(
                        f"Node {node.node_id} depends on unknown node {dep}"
                    )

        # Simple cycle detection via DFS
        visited = set()
        rec_stack = set()

        def has_cycle(node_id: str) -> bool:
            visited.add(node_id)
            rec_stack.add(node_id)
            for dep in self.nodes[node_id].dependencies:
                if dep not in visited:
                    if has_cycle(dep):
                        return True
                elif dep in rec_stack:
                    return True
            rec_stack.remove(node_id)
            return False

        for node_id in self.nodes:
            if node_id not in visited:
                if has_cycle(node_id):
                    raise ValueError("DAG contains a cycle")

    async def _execute_node(self, node: DAGNode, context: DAGContext) -> NodeResult:
        """Execute a single node with retries and timeout."""
        logger.info(f"[{self.run_id}] Starting node: {node.node_id}")
        start_time = time.time()
        attempts = 0

        for attempt in range(node.max_retries + 1):
            attempts = attempt + 1
            try:
                logger.debug(f"[{self.run_id}] Node {node.node_id} attempt {attempts}")
                result = await asyncio.wait_for(
                    node.func(context), timeout=node.timeout_seconds
                )
                duration = time.time() - start_time
                logger.info(
                    f"[{self.run_id}] Node {node.node_id} succeeded "
                    f"in {duration:.2f}s (attempt {attempts})"
                )
                return NodeResult(
                    node_id=node.node_id,
                    status=NodeStatus.SUCCESS,
                    output=result,
                    duration_seconds=duration,
                    attempts=attempts,
                )
            except asyncio.TimeoutError as e:
                duration = time.time() - start_time
                logger.warning(
                    f"[{self.run_id}] Node {node.node_id} timeout "
                    f"after {node.timeout_seconds}s (attempt {attempts})"
                )
                if attempt < node.max_retries:
                    backoff = node.retry_backoff_base**attempt
                    logger.info(f"[{self.run_id}] Retrying in {backoff:.1f}s...")
                    await asyncio.sleep(backoff)
                else:
                    return NodeResult(
                        node_id=node.node_id,
                        status=NodeStatus.FAILED,
                        error=e,
                        duration_seconds=duration,
                        attempts=attempts,
                    )
            except Exception as e:
                duration = time.time() - start_time
                logger.error(
                    f"[{self.run_id}] Node {node.node_id} failed: {e}",
                    exc_info=True,
                )
                if attempt < node.max_retries:
                    backoff = node.retry_backoff_base**attempt
                    logger.info(f"[{self.run_id}] Retrying in {backoff:.1f}s...")
                    await asyncio.sleep(backoff)
                else:
                    return NodeResult(
                        node_id=node.node_id,
                        status=NodeStatus.FAILED,
                        error=e,
                        duration_seconds=duration,
                        attempts=attempts,
                    )

        # Should not reach here, but handle it
        return NodeResult(
            node_id=node.node_id,
            status=NodeStatus.FAILED,
            error=Exception("Max retries exceeded"),
            duration_seconds=time.time() - start_time,
            attempts=attempts,
        )

    async def execute(self) -> DAGContext:
        """Execute the DAG with concurrency for independent nodes."""
        context = DAGContext(run_id=self.run_id)
        context.shared_data.update(self.initial_shared_data)
        logger.info(
            f"[{self.run_id}] Starting DAG execution with {len(self.nodes)} nodes"
        )

        pending_nodes = set(self.nodes.keys())
        running_tasks = {}

        while pending_nodes or running_tasks:
            # Find nodes ready to run (dependencies satisfied)
            ready_nodes = []
            for node_id in list(pending_nodes):
                node = self.nodes[node_id]

                # Check if all dependencies are complete (either SUCCESS or FAILED)
                all_deps_complete = all(
                    dep in context.results for dep in node.dependencies
                )

                # Check if any REQUIRED dependency failed
                required_dep_failed = any(
                    dep in context.results
                    and context.results[dep].status == NodeStatus.FAILED
                    and self.nodes[dep].required
                    for dep in node.dependencies
                )

                if required_dep_failed:
                    # Skip node if required dependency failed
                    logger.warning(
                        f"[{self.run_id}] Skipping node {node_id} due to failed required dependencies"
                    )
                    context.results[node_id] = NodeResult(
                        node_id=node_id, status=NodeStatus.SKIPPED
                    )
                    pending_nodes.remove(node_id)
                elif all_deps_complete:
                    # All dependencies complete (successful or failed non-required ones)
                    ready_nodes.append(node_id)

            # Start all ready nodes concurrently
            for node_id in ready_nodes:
                node = self.nodes[node_id]
                task = asyncio.create_task(self._execute_node(node, context))
                running_tasks[node_id] = task
                pending_nodes.remove(node_id)

            # Wait for at least one task to complete
            if running_tasks:
                done, _ = await asyncio.wait(
                    running_tasks.values(), return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    # Find which node completed
                    for node_id, t in list(running_tasks.items()):
                        if t == task:
                            result = await task
                            context.results[node_id] = result
                            del running_tasks[node_id]
                            break
            elif not ready_nodes and pending_nodes:
                # If nothing is ready and nothing is running, we're stuck
                logger.error(
                    f"[{self.run_id}] DAG stuck with pending nodes: {pending_nodes}"
                )
                for node_id in pending_nodes:
                    context.results[node_id] = NodeResult(
                        node_id=node_id,
                        status=NodeStatus.FAILED,
                        error=Exception("DAG execution stuck"),
                    )
                break

        # Log summary
        success_count = sum(
            1 for r in context.results.values() if r.status == NodeStatus.SUCCESS
        )
        failed_count = sum(
            1 for r in context.results.values() if r.status == NodeStatus.FAILED
        )
        skipped_count = sum(
            1 for r in context.results.values() if r.status == NodeStatus.SKIPPED
        )
        logger.info(
            f"[{self.run_id}] DAG execution complete: "
            f"{success_count} succeeded, {failed_count} failed, {skipped_count} skipped"
        )

        return context
