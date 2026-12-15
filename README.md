# tool-dag-orchestrator

零依赖的工具调用 DAG 编排器：把 Agent 的工具调用建模成有向无环图，拓扑分层、同层线程池并行、失败按策略重试、上游输出通过 `${dep}` 占位符注入下游入参，并产出全链路事件日志与执行摘要。

## 1. 项目介绍

Agent 调用工具时，很多调用之间存在依赖（摘要要先抓取资料、评分要基于摘要）。串行执行浪费时间，无序并行又会拿到缺失入参。本项目独立重写工具编排的核心机制，用 DAG 显式表达依赖，同层并行以压缩延迟，重试与短路提升鲁棒性。纯标准库、可离线复现。

参考项目与出处：

- ModelEngine-Group/nexent — https://github.com/ModelEngine-Group/nexent （统一工具/技能/编排与约束控制平面）
- openai/swarm — https://github.com/openai/swarm （轻量多智能体编排）
- docker/compose-for-agents — https://github.com/docker/compose-for-agents （用 Compose 编排 agent 运行时与工具）

## 2. 核心架构

```
Tool(name, fn)              可执行工具注册
Node(id, tool, params,       调用节点: 静态参数 + depends + ${dep} 占位符
     depends, retry)         + 重试次数/间隔
        │
ToolDAG
   ├─ register_tool/add_node   构建图
   ├─ validate()               校验工具存在/依赖存在/无环
   ├─ topological_layers()     Kahn 分层, 同层可并行
   ├─ resolve_params()         占位符 -> 上游真实输出(递归 dict/list)
   ├─ _execute_node()          单节点执行 + 重试 + 计时 + 事件日志
   ├─ run()                    按层 ThreadPoolExecutor 并行, 失败可短路
   └─ summary()/to_json()      观测: 成功率/耗时/事件
```

关键设计：Kahn 拓扑排序把图压成分层，层内节点互不依赖，直接并行；层间严格串行以保证上游输出就绪。`resolve_params` 递归替换 `${dep}` 占位符，输出统一转字符串——因此下游工具需自行转回数值（demo 中 `tool_render` 用 `float()`）。失败策略 `stop_on_failure` 可短路，避免下游拿脏数据继续跑。

## 3. 目录结构

```
tool-dag-orchestrator/
├── src/tool_dag.py             # 核心实现（345 行，库 + demo）
├── tests/
│   ├── test_tool_dag.py        # 13 项 unittest 断言
│   └── make_screenshots.py
├── screenshots/
│   ├── 01-demo.png
│   └── 02-tests.png
├── README.md
└── .gitignore
```

## 4. 运行过程（真实实测输出）

```bash
$ python -m unittest discover -s tests
.............
----------------------------------------------------------------------
Ran 13 tests in 0.003s

OK
```

```bash
$ python src/tool_dag.py
================================================================
Tool DAG Orchestrator · Demo
================================================================
拓扑分层: [['n_fetch'], ['n_sum'], ['n_score'], ['n_render']]
校验: 通过

--- 节点结果 ---
  n_fetch[OK] attempts=1 0.05ms out=资料[agent 编排]: 关键结论 A=12, B=30
  n_sum[OK] attempts=1 0.03ms out=摘要: 资料[agent 编排]: 关键结论 A=12, B=30...
  n_score[OK] attempts=1 0.02ms out=3.4
  n_render[OK] attempts=1 0.04ms out=报告(评分3.40): 摘要: 资料[agent 编排]...

--- 执行摘要 --- {'total': 4, 'succeeded': 4, 'failed': 0, 'total_elapsed_ms': 0.14}

--- 事件日志(部分) ---
  [INFO] DAG 共 4 层, 4 节点
  [INFO] --- 第1层并行执行: ['n_fetch'] ---
  [INFO] n_fetch 成功 (第1次)
  ...
```

## 5. 截图说明

- `screenshots/01-demo.png`：真实运行 demo 的输出，展示拓扑分层、各节点结果、执行摘要与事件日志。
- `screenshots/02-tests.png`：`python -m unittest discover -s tests` 真实输出，13 项断言通过。
- 中文用 `C:/Windows/Fonts/msyh.ttc` 微软雅黑渲染。

## 6. 与参考项目的差距

- nexent 是完整的低代码平台，含约束检查、反馈回路与可视化控制平面；本项目聚焦 DAG 调度内核，无 UI 与约束 DSL。
- swarm 侧重 agent 间交接(handoff)；本项目侧重工具级依赖编排，两者可互补。
- 占位符输出统一字符串化，数值下游需手动转型；未支持结构化对象直传。
- 失败短路是粗粒度的；未实现「跳过失败节点、执行其余独立分支」的部分容错。
- 未来可加：动态 DAG(运行时增删节点)、基于资源预算的调度、结构化输出传参、断点续跑。

## 许可

MIT License.
