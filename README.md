# 半双工共享链路 · 配额调度仿真与三项核算校验

模拟多组终端共享一条**半双工、时隙化**链路：数据帧与确认帧（ACK）都占用同一个
时隙。固定事件脚本先制造一段**连续 ACK 丢失**（确认全部被丢弃），发送端超时后
持续重传；若调度器无条件优先重传，重传风暴会挤掉仍能顺利发送新数据的其他组。
本仓库实现了在 **ACK / 重传 / 新数据** 三类业务之间分配配额、并为**每组保留最低
可用频率**的两级配额调度器，并用独立审计器从逐时隙轨迹重算：

1. **端到端交付**（每组注入数 / 接收端首次收到数 / 发送端收到 ACK 数）；
2. **实际时隙**（时隙连续编号 + `类别 × 成败` 台账，逐项求和对平）；
3. **重复发送量**（每条消息首次发送之后的每次发送 = 重复数据帧；ACK 重试同理）。

所有数字均由固定脚本确定性产生（无随机数），`python3 run_scenario.py` 可一键复现。

## 运行

仅需 Python 3.11 标准库（无第三方依赖）：

```bash
python3 run_scenario.py                 # 运行固定脚本：配额调度 + 朴素基线对照 + 审计
python3 run_scenario.py --quiet          # 只输出一行结论（退出码 0/1 表示校验是否通过）
python3 -m halflink                      # 等价入口
python3 -m unittest discover -s tests -v # 29 个单元/集成/CLI 测试
make run                                 # 同上
make test                                # 测试
```

运行后在 `artifacts/` 写出：

- `report.txt`：完整中文报告（交付表、时隙台账、重复量、配额兑现、突发核验、审计明细、对照实验）；
- `trace_quota.csv` / `trace_naive.csv`：逐时隙原始轨迹（审计的唯一事实来源）；
- `metrics.json`：脚本、全部审计检查、汇总指标与分组指标。

也可以用 `--script my_script.json` 载入自己的固定事件脚本（schema 见文末）。
仓库自带导出的 canonical 脚本 `scenarios/fixed_ack_burst.json`，可直接：

```bash
python3 run_scenario.py --script scenarios/fixed_ack_burst.json --out artifacts_json
```

## 目录结构

```
halflink/
  model.py        # 领域模型：EventScript / LossWindow / AckBurst / Message / AckItem / SlotRecord
  script.py       # 固定事件脚本：canonical 场景（ACK 黑洞 + 恢复突发）与等负载公平场景
  scheduler.py    # QuotaScheduler（窗口配额 + 组级 LRU 轮转下限）与 StrictRetxScheduler（朴素基线）
  simulator.py    # 离散时隙引擎：协议状态机、RTO、接收端去重、ACK 链、轨迹记录
  accounting.py   # 独立审计器：只从 SlotRecord 重建台账 + 14 项一致性/策略/脚本检查
  report.py       # 中文报告与 CSV/JSON 产物
  cli.py          # 命令行入口
run_scenario.py   # 仓库根入口
tests/            # unittest 测试（同样可被 pytest 收集）
```

## 模型与计时口径

- 时隙编号 `0,1,2,…` 连续；每个时隙**恰好一个帧**占用链路，帧类型为
  `data_new`（消息首次发送）、`data_retx`（同一消息的重传）或 `ack`（确认）。
  默认场景是工作驱动的：所有消息端到端确认后立即停止，因此没有空闲时隙；
  模型仍保留 `idle` 类别以支持固定时长脚本。
- 每条消息有全局唯一 id（`组id-序号`）。发送端维护 `new → in_flight → acked`
  状态与固定 RTO（默认 6 时隙）：发送后 `rto_due = 本时隙 + RTO`，到期才可重传，
  审计器会逐对相邻发送间隔校验 `gap >= RTO`。
- 接收端对每条**唯一消息**只在首次成功收到时生成一条 ACK 链（一个 `AckItem`）；
  ACK 帧在 ACK 时隙中按 FIFO 队首重发，直到某帧成功送达，随后该消息标记
  `acked`。重复数据副本不再生成新 ACK —— 这样“一条消息 ↔ 一条 ACK 链”，
  交付与重复量都可以逐点核对。
- 信道由固定脚本决定成败：`LossWindow(kind="ack"|"data", start, end)` 为半开
  区间，区间内对应类型的帧全部丢失；`AckBurst(start, length)` 在恢复点授予
  至多 `length` 个连续 ACK 优先时隙（队列空则提前让位），用于制造并核验
  恢复后的确认突发。

## 配额调度设计（`QuotaScheduler`）

**第一级：三类业务的窗口配额。** 配置份额 `ack=0.25 / retx=0.35 / new=0.40`，
窗口 `W=12`。每个窗口用最大余数法把 `W` 个时隙精确分成预算
`{ack:3, retx:4, new:5}`（预算之和恒等于 W）。每个时隙在**当前有队列**的类别中，
选择“剩余配额 `budget - used` 最大”的类别（并列按 `ack > retx > new` 确定性
破平）。某类别空闲时其预算自动被其他类别使用（工作守恒，不浪费时隙）。
单元测试用全回载合成上下文验证：每个窗口的实际类别计数与预算**逐窗精确相等**；
单类空闲时 12 个时隙全部分配给其余类别。

**第二级：每组最低可用频率。** 数据类别（新数据/重传）胜出后，在该类别当前
有候选工作的组中，按**最久未服务（LRU）轮转**选择组与队首消息；从未服务的组
优先，并列按脚本组序。`m` 个持续有候选工作的组严格循环 `g0→g1→g2→…`，
每组每 `m` 个数据时隙至少轮到一次。等负载 3×10 场景下，三组实际数据时隙为
`20 / 19 / 18`（极差 ≤ 2），全部检查通过。

**脚本突发优先。** `AckBurst` 生效且 ACK 队列非空时，引擎以
`script-event:forced-ack-burst` 原因强制 ACK（仍计入配额台账与轨迹），
其余时隙完全由配额策略决定。

**朴素对照（`StrictRetxScheduler`）。** 固定优先级 `retx > ack > new`、类内
全局 FIFO、无组级公平。它复现题目描述的病态：ACK 黑洞期间重传持续占用时隙，
另外两组的新数据被完全挤出。

## 固定脚本与预期核算结果

`halflink/script.py:build_fixed_script()` 是唯一的 canonical 脚本：

- 3 组非对称负载：`g0=14`、`g1=8`、`g2=6`，共 **28** 条消息，均在 slot 0 到达；
- 脚本化数据丢失窗口 `[8,11)`（3 个时隙，覆盖首次发送丢失 → 触发补救重传）；
- 连续 ACK 丢失窗口 `[14,54)`（40 个时隙，期间 10 个 ACK 帧全部丢失）；
- slot 54 恢复并触发 `AckBurst(54, 16)`：恢复时积压 20 条 ACK，
  从 54 起形成 **16 个连续成功 ACK** 的突发游程。

配额调度的确定性结果（测试中逐数钉死，改动会立即让测试失败）：

| 核算维度 | 数值 |
|---|---|
| 实际时隙总数 | **87**（`data_new=28, data_retx=21, ack=38, idle=0`） |
| 帧成败 | 成功 76 / 丢失 11（数据丢 1、ACK 丢 10） |
| 端到端交付 | 接收端首次收到 **28/28**；发送端 ACK 确认 **28/28**（g0 14 / g1 8 / g2 6） |
| 重复数据帧（重传） | **21**（= `data_retx` 时隙数 = Σ(发送次数−1)；其中 20 个是重复副本、1 个补救了首次数据丢失） |
| 重复 ACK 发送 | **10**（38 次 ACK 尝试 − 28 条 ACK 链） |
| 恢复突发 | 恢复点积压 20；连续成功 ACK 游程 **16**；突发窗口成功 ACK 16 |

与朴素基线同一脚本对照：

| 指标 | 配额调度 | 朴素重传优先 |
|---|---:|---:|
| 完成（E2E 28/28） | 是，87 时隙 | 是，96 时隙 |
| 重复数据帧 | 21 | 27 |
| ACK 尝试 / 重复 ACK | 38 / 10 | 41 / 13 |
| **恢复点 slot 54 前各组已首发新数据** | **g0=11, g1=8, g2=6（两组轻载组全部发完）** | **g0=9, g1=0, g2=0（被重传风暴挤掉）** |

朴素运行的九条会计恒等式同样全部对平——对照实验只比较调度行为，不放松核算。

## 审计器如何“算准”

`accounting.audit_run(result)` 只读取 `result.slots`（原始轨迹）重建
`TraceLedger`，再与引擎状态交叉核对，输出 15 项结构化检查（CLI 退出码取决于
配额运行是否完成且全部检查通过）：

- `slots_contiguous`：时隙编号严格 `0..N-1`；
- `slot_category_sum` / `frame_outcome_sum`：类别之和、成败之和都等于总时隙；
- `frame_references_valid`：每帧引用脚本内存在的组与消息，id 前缀一致；
- `attempt_numbering_and_state`：每条消息的数据/ACK 帧序号恰为 `1..k`，
  且与引擎 `send_count` / `AckItem.attempts` 一致；
- `new_once_rule`：每条消息恰好一个 `data_new` 且 `attempt=1`；
- `rto_spacing`：同消息相邻数据发送间隔 ≥ RTO；
- `ack_chain_semantics`：每条消息至多一个成功 ACK、它是最后一次 ACK 尝试、
  且晚于首次数据接收；ACK 项集合 == 接收端交付集合；状态 acked 集合 == 轨迹重建集合；
- `duplicate_conservation`：`data_retx 数 == 重复帧求和 == Σ(send_count-1)`；
- `run_completed` / `full_delivery`：28/28 端到端交付且逐组相等；
- `ack_blackout_effective`：黑洞窗口内 ACK 帧确实全部丢失且确有发送；
- `recovery_ack_burst`：按轨迹重算恢复点积压量，校验突发头部全部为成功 ACK
  且连续游程达到脚本授予长度；
- `quota_rule_pointwise`：用脚本份额/窗口独立重算预算，逐时隙复算调度选择
  是否正是“合格类别中剩余配额最大者”（强制突发时隙跳过）；
- `group_floor_turn_rule`：仅凭轨迹 + 脚本（到达时刻、RTO）重放每条消息状态，
  重建每个时隙**按类别**的候选组集合，逐数据时隙验证 LRU 轮转选择。

测试还包含**防橡皮图章**用例：篡改引擎 `send_count` 或轨迹中的一个 `outcome`，
审计必须报 FAIL（`tests/test_simulator_accounting.py`）。

## 自定义事件脚本 JSON

```json
{
  "name": "my-script",
  "rto": 6,
  "max_slots": 400,
  "window": 12,
  "group_min_share": 0.3333,
  "class_shares": {"ack": 0.25, "retx": 0.35, "new": 0.40},
  "groups": [
    {"gid": "g0", "messages": 14, "arrival_slot": 0, "arrival_step": 0, "weight": 1.0},
    {"gid": "g1", "messages": 8}
  ],
  "loss_windows": [
    {"kind": "ack", "start": 14, "end": 54},
    {"kind": "data", "start": 8, "end": 11}
  ],
  "ack_burst": {"start": 54, "length": 16}
}
```

`class_shares` 三项之和必须为 1；`loss_windows` 区间半开；`ack_burst` 可省略。

## 设计说明与边界

- 确定性优先：没有随机数，信道行为全部来自固定脚本；同一脚本任意次运行的
  轨迹逐字段相同（有测试锁定）。若需要随机丢包，可在 `EventScript` 之外扩展
  信道规则，审计器只依赖 `SlotRecord`，无需改动核算。
- ACK 采用“每唯一消息一条 ACK 链、失败由 ACK 类时隙重试到成功”的建模，
  因而端到端交付语义清晰；这对应链路层 ACK 持久重发，发送端同时用 RTO
  重传数据，两者独立计数、互不混淆。
- 配额是**策略层**保证（长期/逐窗份额 + 组级轮转下界），不是硬实时调度；
  脚本突发事件是场景输入，在所有调度器上一致生效，保证对照公平。
