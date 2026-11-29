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

`python -m watchcourt.load_surface fixtures/load-surface.json`

`python -m watchcourt.load_surface produce --native guard-native.sqlite --output guard.sqlite --fixture fixtures/load-surface.json --contract guard`

`python -m watchcourt.load_surface produce --native maintenance-native.sqlite --output maintenance.sqlite --fixture fixtures/load-surface.json --contract maintenance`

`python -m unittest discover -s tests -v`



正常与失败 fixture 可按上述顺序在同一数据库中执行。demo 按完整业务依赖顺序加载 `fixtures/path.json`；建议对 demo 使用空数据库路径。

每条命令必须有唯一 `event_id`。同一编号及内容重试返回原结果；同一编号不同内容返回 `event_identity_conflict`。事件输入、结果与业务表在一个 `BEGIN IMMEDIATE` 事务中写入。

replay 从原始事件重建独立内存数据库，比较每条决定和所有业务表；它校验的是本地确定性，不代表已接入真实 Kubernetes、云平台或硬件。

## 二维负载阈面出件

`watchcourt/load_surface.py` 提供离线调谐台的阈面出件入口。

* `install(path, samples, card, contract, levels, budget, step)` 是本地接件器：接收纸样（来源回执与逐档阈值），核对来源、整数槽位、双轴偏序、真实副本步幅、守护下限与维修预算，然后在一个 `BEGIN IMMEDIATE` 事务内整体替换冷表 `surface`；任何拒件都会留下冷空表。
* `produce(native, output, contract, ...)` 是正式入口：从原生采样账的当前实际受执回执读取样本（镜像中可见 UID 对应的已执行回执），精确求解整数最小损失阈面，再交给 `install`。它不枚举阈值笛卡尔组合，最多支持 96 个稀疏负载档。守护契约只允许上抬，交付逐档最小上包络；维修契约允许上下调，按队列、副本升序后的整表字典序取并列首件。
* 阈值为 `0..levels-1` 的整数，权重为正整数，相同 `(queue, replicas)` 坐标不能作为不同调谐档。
* `python -m watchcourt.load_surface produce --fixture ...` 先按真实历史、镜像与门禁链路灌入样本，再装件；加 `--total-order` 将普通全序作为额外约束。拒件时退出码为 2。
* `audit` 保留四档小规模枚举，作为人工真值的独立断言。



## 运行边界

离线模拟资源版本、Watch 事件与 LIST 快照，不连接真实 API Server。
