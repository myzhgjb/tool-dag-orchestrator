"""Tool DAG Orchestrator - 零依赖的工具调用 DAG 编排器.

灵感来源:
    - ModelEngine-Group/nexent (https://github.com/ModelEngine-Group/nexent)
      统一工具/技能/编排与控制平面
    - openai/swarm (https://github.com/openai/swarm) 轻量多智能体编排
    - docker/compose-for-agents (https://github.com/docker/compose-for-agents)

核心思想:
    Agent 的工具调用往往有依赖关系( B 需要 A 的输出 ). 本项目把工具调用
    建模成有向无环图(DAG): 拓扑排序分层 -> 同层并行执行 -> 失败按策略重试
    -> 输出按依赖名注入下游入参 -> 全链路可观测(事件日志 + 成本计时).
    纯标准库, 用线程池实现同层并行, 可离线复现.

本文件既是库也是可运行 demo: python src/tool_dag.py
"""

from __future__ import annotations

import json
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

ToolFn = Callable[[Dict[str, Any]], Any]


# ---------------------------------------------------------------------------
# 工具与节点
# ---------------------------------------------------------------------------
@dataclass
class Tool:
    """一个可执行工具: 名称 + 实现函数 + 描述."""

    name: str
    fn: ToolFn
    description: str = ""

    def invoke(self, params: Dict[str, Any]) -> Any:
        return self.fn(params)


@dataclass
class Node:
    """DAG 中的一个工具调用节点.

    depends: 依赖的上游节点 id, 其输出会以 {上游id: 输出} 注入 params.
    params: 静态入参模板, 可用 "${dep_id}" 占位符引用上游输出.
    retry: 最大重试次数; retry_delay: 重试间隔(秒, demo 中设 0).
    """

    id: str
    tool: str
    params: Dict[str, Any] = field(default_factory=dict)
    depends: List[str] = field(default_factory=list)
    retry: int = 0
    retry_delay: float = 0.0

    def __post_init__(self) -> None:
        self.params = dict(self.params)
        self.depends = list(self.depends)


# ---------------------------------------------------------------------------
# 执行记录
# ---------------------------------------------------------------------------
@dataclass
class NodeResult:
    node_id: str
    ok: bool
    output: Any = None
    error: str = ""
    attempts: int = 0
    elapsed_ms: float = 0.0

    def to_dict(self) -> dict:
        return {
            "node": self.node_id,
            "ok": self.ok,
            "output": self.output,
            "error": self.error,
            "attempts": self.attempts,
            "elapsed_ms": round(self.elapsed_ms, 2),
        }


@dataclass
class Event:
    ts: float
    level: str
    message: str

    def to_dict(self) -> dict:
        return {"level": self.level, "message": self.message}


class DAGError(Exception):
    """DAG 结构错误(循环/缺失依赖/未知工具)."""


# ---------------------------------------------------------------------------
# DAG 编排器
# ---------------------------------------------------------------------------
class ToolDAG:
    """构建并执行工具调用 DAG, 拓扑分层 + 同层并行 + 失败重试."""

    def __init__(self, max_workers: int = 4) -> None:
        self.tools: Dict[str, Tool] = {}
        self.nodes: Dict[str, Node] = {}
        self.max_workers = max_workers
        self.events: List[Event] = []
        self.results: Dict[str, NodeResult] = {}
        self._lock = threading.Lock()

    # ---- 构建 ----
    def register_tool(self, tool: Tool) -> None:
        if tool.name in self.tools:
            raise DAGError(f"duplicate tool: {tool.name}")
        self.tools[tool.name] = tool

    def add_node(self, node: Node) -> None:
        if node.id in self.nodes:
            raise DAGError(f"duplicate node: {node.id}")
        self.nodes[node.id] = node

    def _log(self, level: str, message: str) -> None:
        with self._lock:
            self.events.append(Event(time.time(), level, message))

    # ---- 校验与拓扑 ----
    def validate(self) -> None:
        for node in self.nodes.values():
            if node.tool not in self.tools:
                raise DAGError(f"node {node.id} uses unknown tool {node.tool}")
            for dep in node.depends:
                if dep not in self.nodes:
                    raise DAGError(f"node {node.id} depends on missing {dep}")
        self.topological_layers()  # 会检测环

    def topological_layers(self) -> List[List[str]]:
        """Kahn 算法: 返回拓扑分层, 同层之间无依赖可并行."""
        indeg = {nid: len(node.depends) for nid, node in self.nodes.items()}
        dependents: Dict[str, List[str]] = defaultdict(list)
        for nid, node in self.nodes.items():
            for dep in node.depends:
                dependents[dep].append(nid)
        ready = [nid for nid, d in indeg.items() if d == 0]
        layers: List[List[str]] = []
        processed = 0
        while ready:
            layer = sorted(ready)
            layers.append(layer)
            next_ready: List[str] = []
            for nid in layer:
                processed += 1
                for child in dependents.get(nid, []):
                    indeg[child] -= 1
                    if indeg[child] == 0:
                        next_ready.append(child)
            ready = next_ready
        if processed != len(self.nodes):
            raise DAGError("cycle detected in DAG")
        return layers

    # ---- 参数解析 ----
    @staticmethod
    def resolve_params(node: Node, outputs: Dict[str, Any]) -> Dict[str, Any]:
        """把 params 中的 ${dep_id} 占位符替换成上游实际输出."""
        def resolve(value: Any) -> Any:
            if isinstance(value, str):
                hit = False
                for dep, out in outputs.items():
                    token = "${" + dep + "}"
                    if token in value:
                        value = value.replace(token, str(out))
                        hit = True
                return value
            if isinstance(value, dict):
                return {k: resolve(v) for k, v in value.items()}
            if isinstance(value, list):
                return [resolve(v) for v in value]
            return value

        return resolve(node.params)

    # ---- 单节点执行(带重试) ----
    def _execute_node(
        self, node: Node, outputs: Dict[str, Any]
    ) -> NodeResult:
        tool = self.tools[node.tool]
        params = self.resolve_params(node, outputs)
        start = time.perf_counter()
        attempts = 0
        last_error = ""
        for attempt in range(node.retry + 1):
            attempts = attempt + 1
            try:
                output = tool.invoke(params)
                elapsed = (time.perf_counter() - start) * 1000
                self._log("INFO", f"{node.id} 成功 (第{attempts}次)")
                return NodeResult(node.id, True, output, "", attempts, elapsed)
            except Exception as exc:  # noqa: BLE001 - 工具失败需转化为结果
                last_error = f"{type(exc).__name__}: {exc}"
                self._log("WARN", f"{node.id} 第{attempts}次失败: {last_error}")
                if attempt < node.retry and node.retry_delay > 0:
                    time.sleep(node.retry_delay)
        elapsed = (time.perf_counter() - start) * 1000
        return NodeResult(node.id, False, None, last_error, attempts, elapsed)

    # ---- 执行整图 ----
    def run(self, stop_on_failure: bool = True) -> Dict[str, NodeResult]:
        """按拓扑分层执行; 同层用线程池并行; 失败可短路或继续."""
        self.validate()
        self.results.clear()
        outputs: Dict[str, Any] = {}
        layers = self.topological_layers()
        self._log("INFO", f"DAG 共 {len(layers)} 层, {len(self.nodes)} 节点")
        aborted = False
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            for layer_no, layer in enumerate(layers, 1):
                if aborted:
                    break
                self._log("INFO", f"--- 第{layer_no}层并行执行: {layer} ---")
                futures = {
                    pool.submit(self._execute_node, self.nodes[nid], outputs): nid
                    for nid in layer
                }
                layer_results: Dict[str, NodeResult] = {}
                for fut in as_completed(futures):
                    nid = futures[fut]
                    layer_results[nid] = fut.result()
                # 按层内声明顺序提交输出, 保证确定性
                for nid in layer:
                    res = layer_results[nid]
                    self.results[nid] = res
                    if res.ok:
                        outputs[nid] = res.output
                    elif stop_on_failure:
                        aborted = True
        if aborted:
            self._log("ERROR", "检测到失败节点, 已短路后续层")
        else:
            self._log("INFO", "DAG 执行完成")
        return dict(self.results)

    def summary(self) -> dict:
        ok = sum(1 for r in self.results.values() if r.ok)
        total = len(self.results)
        total_ms = sum(r.elapsed_ms for r in self.results.values())
        return {
            "total": total,
            "succeeded": ok,
            "failed": total - ok,
            "total_elapsed_ms": round(total_ms, 2),
        }

    def to_json(self) -> str:
        return json.dumps(
            {
                "summary": self.summary(),
                "results": {k: v.to_dict() for k, v in self.results.items()},
                "events": [e.to_dict() for e in self.events],
            },
            ensure_ascii=False,
            indent=2,
        )


# ---------------------------------------------------------------------------
# Demo 工具
# ---------------------------------------------------------------------------
def tool_fetch(params: Dict[str, Any]) -> str:
    topic = params.get("topic", "unknown")
    return f"资料[{topic}]: 关键结论 A=12, B=30"


def tool_summarize(params: Dict[str, Any]) -> str:
    source = params.get("source", "")
    return f"摘要: {source[:40]}..."


def tool_score(params: Dict[str, Any]) -> float:
    text = params.get("text", "")
    return 0.5 + 0.05 * len(text)


def tool_render(params: Dict[str, Any]) -> str:
    # 占位符替换后 score 是字符串, 需转回数值再格式化
    score = float(params.get("score", 0))
    return f"报告(评分{score:.2f}): {params.get('summary','')}"


def tool_flaky(params: Dict[str, Any]) -> str:
    """演示重试: 首次失败, 第二次成功."""
    state = params.get("_state")
    if state is None or state["count"] < 1:
        state = params.get("_state_ref", {})
        state["count"] = state.get("count", 0) + 1
        raise RuntimeError("临时故障")
    return "恢复成功"


def build_demo_dag() -> ToolDAG:
    dag = ToolDAG(max_workers=3)
    dag.register_tool(Tool("fetch", tool_fetch, "抓取资料"))
    dag.register_tool(Tool("summarize", tool_summarize, "生成摘要"))
    dag.register_tool(Tool("score", tool_score, "质量评分"))
    dag.register_tool(Tool("render", tool_render, "渲染报告"))
    dag.add_node(Node("n_fetch", "fetch", {"topic": "agent 编排"}))
    dag.add_node(Node("n_sum", "summarize", {"source": "${n_fetch}"}, ["n_fetch"]))
    dag.add_node(Node("n_score", "score", {"text": "${n_sum}"}, ["n_sum"]))
    dag.add_node(
        Node(
            "n_render", "render",
            {"summary": "${n_sum}", "score": "${n_score}"},
            ["n_sum", "n_score"],
        )
    )
    return dag


def demo() -> None:
    dag = build_demo_dag()
    print("=" * 64)
    print("Tool DAG Orchestrator · Demo")
    print("=" * 64)
    print("拓扑分层:", dag.topological_layers())
    dag.validate()
    print("校验: 通过")
    results = dag.run()
    print("\n--- 节点结果 ---")
    for nid, res in results.items():
        flag = "OK" if res.ok else "FAIL"
        print(f"  {nid}[{flag}] attempts={res.attempts} {res.elapsed_ms:.2f}ms out={res.output}")
    print("\n--- 执行摘要 ---", dag.summary())
    print("\n--- 事件日志(部分) ---")
    for e in dag.events[:10]:
        print(f"  [{e.level}] {e.message}")


if __name__ == "__main__":
    demo()
