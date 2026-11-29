# 控制器 Watch 断档与重同步仲裁台

# 项目生成提示词：控制器 Watch 断档与重同步仲裁台

面向Kubernetes 控制器开发者实现独立可运行的云原生控制面素材源项目。控制器用 Watch 维护资源镜像；API 历史 compact、书签乱序与全量快照竞争时，必须判断本地镜像是否足以执行调谐，而不是把事件流告警当成完整状态。边界：离线模拟资源版本、Watch 事件与 LIST 快照，不连接真实 API Server。

技术栈：Python 3.11+ 标准库、SQLite、unittest；`python -m watchcourt` 单命令启动。所有写操作采用 SQLite IMMEDIATE 事务，业务请求按对象 UID、代际与内容摘要幂等；冲突、乱序、部分失败与迟到回执保留原始证据。



## 业务入口与持久状态

| 子系统 | 对象与决定 | 持久实体 |

| --- | --- | --- |

| 版本历史簿 | API 资源版本与 compact 边界及其关联业务凭据：裁定某游标能否无缺口继续增量读取 | resource_versions, watch_events, compact_marks |

| 镜像恢复庭 | 控制器局部资源镜像及其关联业务凭据：裁定 LIST 快照与 Watch 接续是否形成完整镜像 | mirror_entries, sync_sessions, snapshot_pages |

| 调谐门禁台 | 控制器动作与观察证明及其关联业务凭据：裁定某动作是否可基于当前观察执行 | reconcile_intents, observation_proofs, execution_receipts |



## 离线运行

在项目根目录执行以下命令。所有输入均为合成样例，SQLite 数据库由命令首次运行时初始化。

`python -m watchcourt history --db state.sqlite --fixture fixtures/history_normal.json`

`python -m watchcourt history --db state.sqlite --fixture fixtures/history_failure.json`

`python -m watchcourt mirror --db state.sqlite --fixture fixtures/mirror_normal.json`

`python -m watchcourt mirror --db state.sqlite --fixture fixtures/mirror_failure.json`

`python -m watchcourt gate --db state.sqlite --fixture fixtures/gate_normal.json`

`python -m watchcourt gate --db state.sqlite --fixture fixtures/gate_failure.json`

`python -m watchcourt demo --db demo.sqlite`

`python -m watchcourt replay --db demo.sqlite`

`python -m watchcourt.pair_test_probe fixtures/reconcile-pairs.json`

`python -m unittest discover -s tests -v`



正常与失败 fixture 可按上述顺序在同一数据库中执行。demo 按完整业务依赖顺序加载 `fixtures/path.json`；建议对 demo 使用空数据库路径。

每条命令必须有唯一 `event_id`。同一编号及内容重试返回原结果；同一编号不同内容返回 `event_identity_conflict`。事件输入、结果与业务表在一个 `BEGIN IMMEDIATE` 事务中写入。

replay 从原始事件重建独立内存数据库，比较每条决定和所有业务表；它校验的是本地确定性，不代表已接入真实 Kubernetes、云平台或硬件。



## 运行边界

离线模拟资源版本、Watch 事件与 LIST 快照，不连接真实 API Server。

## 离线调谐验收架（四轴成对覆盖）

`watchcourt/reconcile_pairs.py` 是纯函数套件求解器：四个模拟轴各为一个比特位，合法套件必须覆盖六对轴的全部 `00/01/10/11` 投影（共 24 格）。它只接受持有真实 `execution_receipts` 的测次，缺回执的组合不会被补造；原点固定在首槽，其余测次按码排序，多份合法件取有序清单字典序首件。

- `greedy(facts, anchor)`：先锁原点，按新增覆盖格数（并列时取离原点改轴最多、再按码择首）贪心构建，再反向逐项删除冗余，得到无单项冗余套件（常规十六回执下为六件）。
- `solve(facts, anchor, slots, interlock)`：精确搜索最小且字典序首件的合法套件；五槽无解时显式返回 `None`。满载灾练授权下 `interlock=True`，原点之后每个测次最多开启一个模拟继电器。
- `decide(...)`：按来源（`stale_profile`）、首槽（`invalid_anchor`）、联锁（`relay_interlock`）、覆盖（`invalid_coverage`）、槽位（`suite_slots_exhausted`）裁决；任何拒绝都不留部分冷件。

`python -m watchcourt.pair_test_probe fixtures/reconcile-pairs.json` 在独立的原生库（history/mirror/gate 真实执行与 replay）和输出库（冷读 `read-<profile>` 回执）上断言两种授权各交五件覆齐 24 格、互换授权过不了实体联锁、普通六件在六槽架可交而五槽架 `suite_slots_exhausted`、写错源 UID 后旧件 `stale_profile` 且冷架为空并按真实回执重算出新五件。

