"""扩容演练引擎：方案枚举 + 事件推进式模拟。

规则要点：
- 拓扑分布约束按 DoNotSchedule + maxSkew 处理：某区绑定后 skew 超过 maxSkew 则不可绑。
- Pod 只能绑到 CPU 足够的 Ready 节点；新节点开机期间不可绑。
- 扩容方案按"整组节点池组合"评估，而不是逐台贪心选池：同一预算/时限下
  只要存在可行组合就必须返回其中一套，避免先开快而小的节点后把预算/时限锁死。
- 复查（等待开机期间）把仍在开机的节点算进未来容量，不为同一缺口重复开机。
- 受总预算与绑定时限约束；无解时不产出任何新增节点，只说明阻碍。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .models import (
    Binding,
    Event,
    NodePool,
    ScaleAction,
    SimulateRequest,
    SimulateResponse,
)

# 候选方案数防御上限：待绑副本 <= 6，正常规模远触不到；触顶说明输入异常，按无解处理。
_PLAN_CAP = 500_000


@dataclass
class _Node:
    name: str
    zone: str
    cpu: float  # 剩余可用 CPU


@dataclass
class _Booting:
    name: str
    zone: str
    cpu: float
    ready_at: int
    pool: str
    cost: float


@dataclass
class _State:
    req: SimulateRequest
    t: int = 0
    bound: Dict[str, int] = field(default_factory=dict)
    ready: List[_Node] = field(default_factory=list)
    booting: List[_Booting] = field(default_factory=list)
    pending: List[str] = field(default_factory=list)
    cost_spent: float = 0.0
    bindings: List[Binding] = field(default_factory=list)
    scale_actions: List[ScaleAction] = field(default_factory=list)
    events: List[Event] = field(default_factory=list)
    boot_seq: int = 0

    def log(self, message: str) -> None:
        self.events.append(Event(at_seconds=self.t, message=message))


def _skew_ok(bound: Dict[str, int], zone: str, max_skew: int) -> bool:
    """在该区再绑 1 个副本后，skew 是否仍 <= maxSkew。"""
    others = [c for z, c in bound.items() if z != zone]
    min_other = min(others) if others else bound[zone] + 1
    return (bound[zone] + 1) - min_other <= max_skew


def _try_bind_ready(st: _State) -> None:
    """在 Ready 节点上尽量绑定：优先当前副本数最少且 skew 允许的区，区内 best-fit。"""
    req = st.req.pod_cpu_request
    while st.pending:
        candidates = [
            z
            for z in st.bound
            if _skew_ok(st.bound, z, st.req.max_skew)
            and any(n.zone == z and n.cpu >= req for n in st.ready)
        ]
        if not candidates:
            return
        zone = min(candidates, key=lambda z: (st.bound[z], z))
        node = min(
            (n for n in st.ready if n.zone == zone and n.cpu >= req),
            key=lambda n: (n.cpu, n.name),
        )
        node.cpu = round(node.cpu - req, 6)
        pod = st.pending.pop(0)
        st.bound[zone] += 1
        st.bindings.append(Binding(pod=pod, zone=zone, node=node.name, bound_at_seconds=st.t))
        st.log(f"绑定 {pod} -> {node.name}（{zone}），该节点剩余 CPU {node.cpu:g}")


def _advance_to_next_ready(st: _State) -> None:
    """推进演练时间到下一台节点 Ready，并把它加入 Ready 集合。"""
    nxt = min(b.ready_at for b in st.booting)
    st.t = nxt
    newly = [b for b in st.booting if b.ready_at == nxt]
    st.booting = [b for b in st.booting if b.ready_at != nxt]
    for b in newly:
        st.ready.append(_Node(name=b.name, zone=b.zone, cpu=b.cpu))
        st.log(f"节点 {b.name}（{b.zone}，来自池 {b.pool}）开机完成，进入 Ready")


def _prune_dominated_pools(pools: List[NodePool]) -> List[NodePool]:
    """剔除同区内被支配的节点池。

    同区两个池 q/p，若 q 开机不慢、费用不高且单台 CPU 不少，且至少一项严格更优，
    则任何用 p 的方案换成同数量 q 都不会更差（费用/时限/容量），p 不必再枚举。
    注意统计量完全相同的池（仅名字不同）互不支配，必须保留。
    """
    kept: List[NodePool] = []
    for i, p in enumerate(pools):
        dominated = False
        for j, q in enumerate(pools):
            if i == j or q.zone != p.zone:
                continue
            no_worse = (
                q.boot_seconds <= p.boot_seconds
                and q.cost_per_node <= p.cost_per_node
                and q.node_available_cpu >= p.node_available_cpu
            )
            strictly_better = (
                q.boot_seconds < p.boot_seconds
                or q.cost_per_node < p.cost_per_node
                or q.node_available_cpu > p.node_available_cpu
            )
            if no_worse and strictly_better:
                dominated = True
                break
        if not dominated:
            kept.append(p)
    return kept


@dataclass
class _PlanResult:
    plan: Tuple[int, ...]  # 每个池开几台，与传入池列表同序
    cost: float
    ok: bool
    finish_at: int
    state: _State


def _simulate_plan(req: SimulateRequest, pools: List[NodePool], plan: Tuple[int, ...]) -> _PlanResult:
    """按给定扩容组合做事件推进模拟。

    组合内所有新节点视为演练开始（t=0）即下发开机：延后下发只会让 Ready 更晚，
    不可能产生更优方案。模拟严格遵守：只在 Ready 且 CPU 足够的节点绑定，
    每次绑定都过 DoNotSchedule/maxSkew。
    """
    st = _State(req=req)
    st.bound = {z.name: z.bound_replicas for z in req.zones}
    st.ready = [_Node(name=n.name, zone=n.zone, cpu=n.available_cpu) for n in req.nodes]
    st.pending = [f"{req.deployment_name}-{i}" for i in range(1, req.pending_replicas + 1)]
    st.log(
        f"演练开始：待绑 {len(st.pending)} 个副本，maxSkew={req.max_skew}，"
        f"预算 {req.budget:g}，时限 {req.deadline_seconds}s"
    )

    cost = 0.0
    for pool_idx, count in enumerate(plan):
        pool = pools[pool_idx]
        for _ in range(count):
            st.boot_seq += 1
            name = f"{pool.name}-node-{st.boot_seq}"
            ready_at = pool.boot_seconds
            cost = round(cost + pool.cost_per_node, 6)
            st.booting.append(
                _Booting(
                    name=name,
                    zone=pool.zone,
                    cpu=pool.node_available_cpu,
                    ready_at=ready_at,
                    pool=pool.name,
                    cost=pool.cost_per_node,
                )
            )
            st.scale_actions.append(
                ScaleAction(
                    pool=pool.name,
                    zone=pool.zone,
                    node=name,
                    ready_at_seconds=ready_at,
                    cost=pool.cost_per_node,
                )
            )
            st.log(
                f"从池 {pool.name} 在 {pool.zone} 扩容 {name}，"
                f"预计 {ready_at}s Ready，费用 {pool.cost_per_node:g}"
            )
    st.cost_spent = cost

    for _ in range(1000):  # 每轮要么绑定、要么推进时间，必然收敛
        _try_bind_ready(st)
        if not st.pending:
            break
        if not st.booting:
            # 没有任何在开机容量，剩余 Pod 无法再绑（skew/CPU/缺池导致的结构性失败）
            return _PlanResult(plan=plan, cost=cost, ok=False, finish_at=st.t, state=st)
        # 复查：在开机节点计入后续容量，等待 Ready，不重复开机
        st.log(f"复查：{len(st.booting)} 台节点仍在开机，等待其 Ready 后继续绑定")
        _advance_to_next_ready(st)
    else:  # pragma: no cover - 防御性兜底
        return _PlanResult(plan=plan, cost=cost, ok=False, finish_at=st.t, state=st)

    return _PlanResult(plan=plan, cost=cost, ok=True, finish_at=st.t, state=st)


def _enumerate_plans(
    pools: List[NodePool], max_nodes: int
) -> Tuple[List[Tuple[int, ...]], bool]:
    """枚举所有开机总台数 <= max_nodes 的池组合（按池顺序的计数元组）。

    返回 (方案列表, 是否触到防御上限)。
    """
    plans: List[Tuple[int, ...]] = []
    capped = False

    def dfs(idx: int, remaining: int, prefix: List[int]) -> None:
        nonlocal capped
        if len(plans) >= _PLAN_CAP:
            capped = True
            return
        if idx == len(pools):
            plans.append(tuple(prefix))
            return
        for count in range(remaining + 1):
            prefix.append(count)
            dfs(idx + 1, remaining - count, prefix)
            prefix.pop()
            if capped:
                return

    dfs(0, max_nodes, [])
    return plans, capped


def _diagnose_structural(req: SimulateRequest) -> List[str]:
    """忽略预算/时限后仍无解：定位具体结构性阻碍（skew、缺池、CPU）。"""
    bound = {z.name: z.bound_replicas for z in req.zones}
    skew_zones = [z for z in bound if _skew_ok(bound, z, req.max_skew)]
    if not skew_zones:
        cur = ", ".join(f"{z}={c}" for z, c in sorted(bound.items()))
        return [
            f"DoNotSchedule/maxSkew={req.max_skew} 限制：各区副本为 {cur}，"
            "任何区再绑都会超 skew，无法通过扩容解决"
        ]
    pools_by_zone: Dict[str, List[NodePool]] = {}
    for p in req.node_pools:
        pools_by_zone.setdefault(p.zone, []).append(p)
    missing = sorted(z for z in skew_zones if z not in pools_by_zone)
    if missing:
        return [f"skew 允许扩容的区 {missing} 没有对应节点池，无法新增节点"]
    unfit = sorted(
        z
        for z in skew_zones
        if all(p.node_available_cpu < req.pod_cpu_request for p in pools_by_zone[z])
    )
    if unfit:
        return [
            f"区 {unfit} 的节点池单台可用 CPU 均小于 Pod 请求 "
            f"{req.pod_cpu_request:g}，开机也绑不上"
        ]
    # 理论上枚举失败还可能由多轮绑定后的 skew 死锁造成，给出兜底说明
    return [
        "现有节点与全部节点池的组合都无法在 DoNotSchedule/maxSkew="
        f"{req.max_skew} 约束下绑齐全部副本（容量分布与 skew 不兼容）"
    ]


def simulate(req: SimulateRequest) -> SimulateResponse:
    pending_n = req.pending_replicas
    start_events = [
        Event(
            at_seconds=0,
            message=(
                f"演练开始：待绑 {pending_n} 个副本，maxSkew={req.max_skew}，"
                f"预算 {req.budget:g}，时限 {req.deadline_seconds}s"
            ),
        )
    ]

    if pending_n == 0:
        st = _State(req=req)
        st.bound = {z.name: z.bound_replicas for z in req.zones}
        st.ready = [_Node(name=n.name, zone=n.zone, cpu=n.available_cpu) for n in req.nodes]
        st.events = list(start_events)
        st.log("无待绑副本，演练直接结束，总费用 0")
        return SimulateResponse(
            feasible=True,
            deployment=req.deployment_name,
            estimated_all_bound_at_seconds=0,
            total_cost=0.0,
            new_nodes_per_zone={},
            scale_actions=[],
            bindings=[],
            events=st.events,
        )

    # 单台 CPU 连一个 Pod 都放不下的池，开多少台都没用，先排除
    fit_pools = [p for p in req.node_pools if p.node_available_cpu >= req.pod_cpu_request]
    fit_pools = _prune_dominated_pools(fit_pools)

    plans, capped = _enumerate_plans(fit_pools, pending_n)
    if capped:
        return SimulateResponse(
            feasible=False,
            deployment=req.deployment_name,
            blockers=[f"候选扩容方案超过防御上限 {_PLAN_CAP}，请缩小演练规模后重试"],
            unbound_pods=[f"{req.deployment_name}-{i}" for i in range(1, pending_n + 1)],
            events=start_events
            + [Event(at_seconds=0, message="演练无解：不产出新增节点计划")],
        )

    best: Optional[_PlanResult] = None
    any_ok = False
    min_finish_any: Optional[int] = None
    min_cost_in_deadline: Optional[float] = None

    for plan in plans:
        result = _simulate_plan(req, fit_pools, plan)
        if not result.ok:
            continue
        any_ok = True
        if min_finish_any is None or result.finish_at < min_finish_any:
            min_finish_any = result.finish_at
        if result.finish_at <= req.deadline_seconds:
            if min_cost_in_deadline is None or result.cost < min_cost_in_deadline:
                min_cost_in_deadline = result.cost
            if result.cost <= req.budget:
                key = (
                    result.finish_at,
                    result.cost,
                    sum(plan),
                    plan,
                )
                if best is None or key < (
                    best.finish_at,
                    best.cost,
                    sum(best.plan),
                    best.plan,
                ):
                    best = result

    if best is not None:
        st = best.state
        st.log(f"全部副本绑齐于 t={st.t}s，总费用 {st.cost_spent:g}")
        new_per_zone: Dict[str, int] = {}
        for a in st.scale_actions:
            new_per_zone[a.zone] = new_per_zone.get(a.zone, 0) + 1
        return SimulateResponse(
            feasible=True,
            deployment=req.deployment_name,
            estimated_all_bound_at_seconds=st.t,
            total_cost=st.cost_spent,
            new_nodes_per_zone=new_per_zone,
            scale_actions=st.scale_actions,
            bindings=st.bindings,
            events=st.events,
        )

    # 无解：按需求不新增节点，只说明阻碍
    blockers: List[str]
    if not any_ok:
        blockers = _diagnose_structural(req)
    elif min_finish_any is not None and min_finish_any > req.deadline_seconds:
        blockers = [
            f"绑定时限不足：不受预算限制的最快方案也要 {min_finish_any}s 才能绑齐，"
            f"超过时限 {req.deadline_seconds}s"
        ]
    else:
        blockers = [
            f"预算不足：时限内可绑齐的方案最低费用 {min_cost_in_deadline:g}，"
            f"超过总预算 {req.budget:g}"
        ]

    return SimulateResponse(
        feasible=False,
        deployment=req.deployment_name,
        blockers=blockers,
        unbound_pods=[f"{req.deployment_name}-{i}" for i in range(1, pending_n + 1)],
        events=start_events
        + [Event(at_seconds=0, message="演练无解：不产出新增节点计划")],
    )
