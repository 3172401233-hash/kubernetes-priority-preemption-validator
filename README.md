# Kubernetes Priority Preemption Validator

面向 Kubernetes 高优先级 Pod 抢占竞态的**纯 Python 标准库确定性校验器**。
它把多个调度周期、过期容量快照、并发烧饼选择、终止请求、事务回滚、节点缓存
对账、有界内存和 SLO 指标建模为可执行状态机，并同时运行安全协调器与故意
保留缺陷的 legacy 负向对照。

本项目不连接真实 Kubernetes 集群，不调用 kube-apiserver，也不执行真实 Pod
终止；它复现题面中的协议顺序和资源账本错误，并用单元测试、真实线程压力、
32 个确定性混沌种子和 JSON 验收报告证明安全不变量。

## 一键验证

```bash
python3 --version          # 需要 Python 3.10+，当前开发环境为 Python 3.14
./run_checks.sh
```

`run_checks.sh` 依次执行：

1. `python3 -m compileall` 语法编译；
2. `python3 -m unittest discover -s tests`，当前为 **22/22 测试通过**；
3. `python3 -m kubernetes_priority_preemption_validator acceptance --strict`，
   最新正式报告为 **94/94 检查通过**，写入
   `artifacts/kubernetes-priority-preemption-report.json`。

常用命令：

```bash
python3 -m unittest discover -s tests -v
python3 -m kubernetes_priority_preemption_validator acceptance --quick --strict
python3 -m kubernetes_priority_preemption_validator acceptance \
  --strict --output artifacts/kubernetes-priority-preemption-report.json
python3 -m kubernetes_priority_preemption_validator demo
python3 -m kubernetes_priority_preemption_validator chaos --cases 32
python3 -m kubernetes_priority_preemption_validator benchmark --operations 12000
python3 -m kubernetes_priority_preemption_validator probe
```

## 复现的故障链

题面描述的问题由以下相互关联的状态错误组成：

- 多个调度器基于不同调度周期的容量和抢占记录选择牺牲者；
- 两个高优先级 Pod 用同一组过期快照得到相同 `(node, victim set)`；
- 低优先级 Pod 已收到终止请求，但旧账本仍把其资源算作可调度容量；
- 两个抢占流程可能重复向同一受害者发送终止请求，并重复预留同一释放量；
- 抢占失败后，事务认领、预留和另一个调度器/节点缓存中的排除集合没有完整撤销；
- 终止中的 Pod 仍可能被普通调度或另一个抢占流程再次分配；
- 抢占记录、牺牲者集合、缓存排除项和等待 Pod 只增长、不设上限；
- 协调开销拖慢正常调度，且缺少收敛时限和 P99 约束。

`legacy.py` 中的 `BuggyPreemptionEngine` 故意保留这些错误。最新负向对照
确定性复现：`low-1`、`low-2` 各收到 **2 次终止请求**；两个高优先级 Pod 预留
同一组受害者；终止中的 Pod 被错误计入可用容量；回滚后另一个调度器缓存仍保留
`fail-v1`、`fail-v2` 排除项；容量周期与抢占记录周期不一致。

## 安全协议

### 1. 调度代次栅栏

每个抢占计划携带：

- `preemptor_uid`
- `preemptor_generation`
- `base_revision`
- `capacity_generation`
- `record_generation`

协调器维护 `active_by_generation[(preemptor_uid, generation)] -> txn_id`。
同一高优先级 Pod 的同一调度代次只能有一个未终结事务和一组有效牺牲者/预留；
旧计划提交时先检查全局 `revision`，再检查代次索引和受害者所有权。失败后若要
重试，必须显式推进到新的 `generation`。

### 2. 原子牺牲者认领与单次终止

`commit_plan()` 在同一把可重入锁内完成：

- 校验快照版本、抢占者状态和代次；
- 校验目标节点、优先级和资源向量；
- 校验每个受害者仍为 `running`、属于目标节点、优先级更低且未被其他事务认领；
- 原子写入 `victim_owners[victim_uid] = txn_id`；
- 创建不可变审计记录、牺牲者集合和事务；
- 发布提交事件并同步所有缓存。

终止请求按确定性受害者顺序发送；同一受害者的重复请求幂等返回。`terminating`
状态的 Pod 带有唯一 `termination_txn_id`，其他流程无法再次终止它。

### 3. 资源账本不出现“半释放容量”

节点资源被拆成四类计数：

- `running_used`：运行中 Pod；
- `terminating_used`：已收到终止请求但尚未消失的 Pod；
- `escrowed_release`：受害者已终止、由当前抢占事务托管的释放量；
- `reserved_capacity`：事务从当前空闲容量中为抢占者锁定的部分。

可用容量始终按以下公式计算：

```text
available = capacity - running_used - terminating_used
            - escrowed_release - reserved_capacity
```

因此，已收到终止请求的 Pod 立即从可调度资源中移除；受害者终止后释放的资源先
进入事务托管，只有绑定抢占者时才原子转换为新的运行用量。事务回滚会清除其
认领、托管和空闲预留；已接受终止的 Pod 不会被错误复活，而是继续保持
`terminating`/`terminated` 并由对账流程处理。

绑定前使用投影账本检查：

```text
projected_available = available + txn.escrowed_release + txn.free_reservation
```

只有投影容量覆盖抢占者需求时才提交绑定。绑定、清除托管/预留和增加抢占者运行
用量在同一个临界区内完成。

### 4. 失败回滚与缓存收敛

`abort_transaction()` 区分两类受害者：

- 仅被认领、尚未接受终止请求：清除 `victim_owners`，恢复为可调度运行 Pod；
- 已接受终止请求：保留 `terminating` 状态和唯一归属，继续计入不可调度资源；
  若已终止，则其资源在失败事务中直接回归通用账本，不再定向预留。

每次权威状态变更后，`CacheRegistry` 用最新 `ClusterSnapshot` 全量同步所有
`SchedulerCache`。缓存中的节点可用量和 `excluded_uids` 必须与账本完全一致；
验收会遍历所有缓存并报告 `missing`、`mismatch` 和 `stale`。

### 5. 并发、混沌和时限

- `stress.py` 使用真实 `threading.Barrier` 和线程池竞争；完整验收为
  24 轮、每轮 8 个线程，共 192 次提交，恰好 24 次成功、168 次过期/冲突拒绝，
  0 个不变量违规；最新报告中的线程竞争墙钟约 89 ms。
- `chaos.py` 对 32 个固定种子执行随机计划、过期提交、普通调度、终止、绑定、
  部分失败和回滚；每 8 步及排空阶段执行完整账本/缓存校验。
- 主场景逻辑收敛时间为 **505 ms**，部分投递失败 Saga 为 **500 ms**，均低于
  **5000 ms** 上限。

### 6. SLO 与真实路径探针

`performance.py` 提供确定性操作成本模型和真实 Python 调度路径探针。默认全量
模型结果：

- 正常调度吞吐比率：**0.9244**，门槛 `>= 0.80`；
- P99 延迟比率：**1.0458**，即增加约 **4.58%**，门槛 `<= 1.15`；
- 12,000 个确定性操作的基线 P99 为 `149.647 us`，安全路径为 `156.494 us`。

真实探针在本机连续执行 3 组、每组 1024 次首选节点调度，安全路径总墙钟约
22 ms，且账本不变量为空。微基准对照只用于实现健康检查；对外 SLO 门槛由可
复现的成本模型和验收报告中的固定阈值判定。

### 7. 真实内存上限

`MemoryLimits` 为所有长期状态设置硬容量，默认值包括：

| 结构 | 上限 |
| --- | ---: |
| 节点 | 128 |
| Pod 权威表 | 4096 |
| 等待 Pod LRU 索引 | 1024 |
| 抢占记录环形缓冲 | 2048 |
| 牺牲者集合环形缓冲 | 1024 |
| 单集合受害者数 | 64 |
| 事务 LRU 映射 | 1024 |
| 调度器缓存 | 16 |
| 每缓存节点 | 128 |
| 每节点排除 Pod | 256 |
| 缓存事件环形缓冲 | 4096 |

`BoundedRing` 记录 `total_added` 和 `evicted`；`BoundedQueue` 满时拒绝；
`BoundedSet`/`BoundedLRUMap` 按容量淘汰最旧条目。`PreemptionCoordinator.memory_report()`
输出当前长度、容量、淘汰计数和保守估算字节数。

## 代码布局

- `kubernetes_priority_preemption_validator/models.py`：资源、Pod/Node、快照、
  计划、记录、事务、回滚报告和内存限制。
- `kubernetes_priority_preemption_validator/bounded.py`：有界 Ring/Queue/Set/LRU
  和对象字节估算。
- `kubernetes_priority_preemption_validator/clock.py`：确定性逻辑时钟。
- `kubernetes_priority_preemption_validator/planner.py`：纯函数牺牲者选择器和
  跨周期混合快照建模。
- `kubernetes_priority_preemption_validator/cache.py`：多调度器节点缓存、
  有界排除集合和一致性检查。
- `kubernetes_priority_preemption_validator/coordinator.py`：锁、代次索引、
  原子认领、资源计数、终止/托管/绑定/回滚状态机和不变量校验。
- `kubernetes_priority_preemption_validator/legacy.py`：缺陷负向对照。
- `kubernetes_priority_preemption_validator/scenarios.py`：主竞态、部分失败
  回滚、干净回滚重试场景。
- `kubernetes_priority_preemption_validator/stress.py`：真实线程竞争压力。
- `kubernetes_priority_preemption_validator/chaos.py`：多种子混沌交错。
- `kubernetes_priority_preemption_validator/boundary.py`：内存容量边界检查。
- `kubernetes_priority_preemption_validator/performance.py`：SLO 模型和墙钟探针。
- `kubernetes_priority_preemption_validator/acceptance.py`：94 项验收聚合和 JSON 报告。
- `kubernetes_priority_preemption_validator/cli.py` / `__main__.py`：命令行入口。
- `tests/`：22 个 `unittest` 回归测试。
- `docs/design.md`：不变量证明和需求追踪矩阵。

## 编程接口示例

```python
from kubernetes_priority_preemption_validator import (
    MemoryLimits, PreemptionCoordinator, Node, Pod, PodStatus, Resource,
)
from kubernetes_priority_preemption_validator.planner import select_victims

coordinator = PreemptionCoordinator(MemoryLimits())
coordinator.add_node(Node("node-a", Resource(8000, 16384)))
for uid in ("low-1", "low-2"):
    coordinator.add_pod(Pod(
        uid=uid, name=uid, priority=10, cpu_millis=2000, memory_mib=4096,
        node_id="node-a", status=PodStatus.RUNNING,
    ))
coordinator.add_pod(Pod(
    uid="high-a", name="high-a", priority=100,
    cpu_millis=4000, memory_mib=8192, status=PodStatus.PENDING, generation=1,
))
coordinator.attach_cache("scheduler-a")

snapshot = coordinator.snapshot()
plan = select_victims(
    snapshot, coordinator.pods["high-a"].view(), "scheduler-a",
    target_node_id="node-a", generation=1,
)
txn = coordinator.commit_plan(plan)
coordinator.dispatch_terminations(txn.txn_id)
for victim_uid in txn.victim_uids:
    coordinator.complete_termination(victim_uid)
coordinator.bind_preemptor(txn.txn_id)
assert coordinator.validate_invariants() == []
```

## 边界说明

这是协议和资源账本的可执行校验模型，不是真实 `kube-scheduler` 补丁或
Kubernetes 集群基准。它不模拟网络延迟、kubelet 优雅终止宽限期的全部细节，
也不替换真实集群中的 leader election、API 幂等和事件 watch 机制；但其代次
栅栏、原子所有权、事务回滚、缓存对账和有界状态规则可直接作为实现真实调度器
修复时的回归规格。
