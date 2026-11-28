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

`python -m watchcourt step-correction --fixture fixtures/step-correction-regression.json`

`python -B -m watchcourt.step_probe fixtures/step-correction.json`

`python -m unittest discover -s tests -v`



正常与失败 fixture 可按上述顺序在同一数据库中执行。demo 按完整业务依赖顺序加载 `fixtures/path.json`；建议对 demo 使用空数据库路径。

每条命令必须有唯一 `event_id`。同一编号及内容重试返回原结果；同一编号不同内容返回 `event_identity_conflict`。事件输入、结果与业务表在一个 `BEGIN IMMEDIATE` 事务中写入。

## 步序修正庭

`watchcourt` 的 `correction` 命令记录一份撤单：只说明哪些已签步被撤回、交付时必须留下的备用底线，绝不读取纸票上预填的量。它从本地 `resource_versions` 的原生记录重读每步语义与观察量，从真实设备 UID 的起盘按原序回放保留步；每步只能在签给自己的 `lo..hi` 内移动，固定量不动，每步后各槽在 `0..cap` 且总量守恒，撤回步不复生效，保留步一个不缺，尾部满足备用底线。在整条保留后缀可履行的完整路线中，按原序逐步优先让本步最接近观察量，同距离优先较小量。

有解时以 `old head + 1` 写为源版本，并在同一事务内经 `deliver` 与 `apply` 推进 `panel-one` 读数镜像；提交前确认镜像游标所见正是本次重算所用的 UID 与版本。无整条合法路线、旧签条串到重挂表盘（UID 不符）或镜像推进不成时，原头与游标都不动，不留部分修正。

`step_probe` 用人工纸票实证真实落源与镜像（plant 交付 `a12/b0/c4/d3`、reserve 交付 `a12/b2/c2/d3`）；`step-correction` 走自动入口，跑 `fixtures/step-correction-regression.json` 的合成席位（两块成功合同、改动真实 reserve、重挂 UID、无解、未知名、超步数与重试）。全部只操作本地合成四槽盘：每盘至多四槽、每槽 0–32 格、至多 16 个有序步骤，不连接集群、网络或真实设备。

replay 从原始事件重建独立内存数据库，比较每条决定和所有业务表；它校验的是本地确定性，不代表已接入真实 Kubernetes、云平台或硬件。



## 运行边界

离线模拟资源版本、Watch 事件与 LIST 快照，不连接真实 API Server。
