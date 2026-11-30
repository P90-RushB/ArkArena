# 私有、可持久化的本地 MOCK 执行（显式启用）

[English](README.md) | 简体中文

本包是 G3 **本地模拟（local-mock）**组件，需要显式导入。该阶段没有改变 harness、provider、评测器、任务、配置、包版本或顶层导出的接线。它不包含网络适配器、SDK、模型工具、动作回调、在线重启、跨 attempt 缓存或生产收据转换。原批准设计为 `G3_MOCK_EXECUTOR_DESIGN.md`，修订 M2。

本文只覆盖 `context.mock_execution`，不代表 SDK 中其他原生执行或 harness 集成。历史设计与审查名称标识原始证据，不是必须随包提供的输入，也不构成安装后运行时验收。

## 可信调用者的最小流程

```python
from agentark_godot.context.summary_rendering import (
    compile_mock_summary_plan, MockRawFit, SummaryRenderPolicy, PinUseBindings,
)
from agentark_godot.context.mock_execution import (
    BudgetConfig, RunJournalBinding, MockExecutionCoordinator,
    DecisionLease, MockCompletion, MockUsage,
)

# context 是由可信的有类型生产者提供、已验证且不可变的 ContextInput。
# run_workspace 与 own_audit_workspace 是分开的私有 FileWorkspace。
config = BudgetConfig(max_calls=50, max_output_tokens_per_call=2048)
binding = RunJournalBinding(run_workspace, config)
coordinator = MockExecutionCoordinator.create_new(binding)
lane = coordinator.open_lane(context.history.scope, own_audit_workspace)
compiled = compile_mock_summary_plan(context, bindings=PinUseBindings.legacy(context))

async def local_mock(encoded_request: bytes, options):
    # 仅用于测试夹具，不执行 provider、文件、工具或动作。
    return MockCompletion(b'{"summary":"Previously observed evidence."}',
                          usage=MockUsage(total_tokens=12))

# 调用者把 MockRawFit 作为尚未执行的预览处理；execute 会拒绝它。
if not isinstance(compiled, MockRawFit):
    lease = DecisionLease(
        scope=context.history.scope, attempt_id=context.current.attempt_id,
        decision_id="unique-decision", incarnation="local-incarnation",
        base_revision=lane.revision,
        deadline=coordinator.now() + 120, per_completion_ceiling=90,
        retirement_generation=lane.retirement_generation,
        clock_domain=coordinator.clock_domain,
    )
    result = await lane.execute(compiled, local_mock, lease)
    assert not result.production_usable
```

示例中的 50 次调用、90 秒 completion 和 120 秒 decision 是调用者显式输入，不是新默认值或经过验证的在线时限。回调**只接收不可变的编码字节，以及不可变、不含秘密的用途、输出和超时选项**。它不接收当前观察、workspace、预算或动作句柄、SourceRef 树、authority、生成的私有来源目录或运行身份字段、私有审计数据。

原始证据不会被清洗：合法来源文本自身可能包含身份、路径或与审计专用 canary 相同的字符串。可信的任意 Python 仍能使用自身的文件系统和网络能力；这不是恶意代码沙箱，也不证明任意注入代码都不会联网。验证仅使用了本地模拟回调。

## 编译器与证据边界

`summary_rendering.py` 根据不可变来源 atom 重建每个请求。唯一的固定摘要 system 契约之后只允许 user 参考消息；可执行工具为空。历史指令、工具交换及混合的任务/动作 pins 都是惰性证据，原始文本和媒体保持完整。显式 `PinUse` 绑定覆盖每个精确名称与摘要。明确声明的 `action_output_contract` 只从摘要输入中排除，仍保留在私有清单和原始动作预览中。不使用 prose 或正则分类；全部 pins 的安全兼容模式为 `legacy_mixed`。

实际本地 codec 为 `context-local-summary-json/1`，默认上限 8,388,608 字节。它内联原始 base64 图片，显式包含 schema、purpose、messages、空 tools、摘要响应格式，并单独版本化控制字段 token 估算。可移植上下文计量与实际本地编码字节保持区分。

全部 leaf 及可选的单次 merge 都预先规划并重新计量；每个实际 merge 笔记按顺序纳入。最终动作**预览**保留原始 pins、当前输入和工具，采用精确的可移植 envelope 计量，不虚构 provider 或动作 wire codec。`transport_verified` 保持 false。严格缩减检查对被替换历史和生成笔记使用同一个 history-block codec。

默认解析上限为：原始响应 65,536 字节、JSON 深度 8、JSON 节点 64。节点统计包括容器、对象键和值；最小摘要对象为 3 个节点、深度 1。上限值本身可接受。解析检查 UTF-8，拒绝重复键、非有限值和未配对代理项，只接受仅含一个非空字符串 `summary` 的对象。动作、工具、混合或额外字段、截断、续接及超限笔记均失败，**不重试**。

有界原始回复，包括无效 JSON 和无效摘要，会保留在私有审计文件中。超限返回字节在**哈希、解码或归档其正文之前**拒绝。`rejected_completion` 记录观察到的长度、上限、原因及有效的已报告用量，并设置 `raw_body_retained=false`、`full_body_hash="not_computed"`。这是明确丢弃超限正文，不是静默截断，也不声称拥有原文摘要。相同有界策略适用于迟到且被拒绝的输出。调用者的 Python 可能在检查前已分配返回值；这里不承诺进程内存沙箱。

## 持久性、范围与计量

可信的 `RunJournalBinding` 绑定 run ID、实际私有 FileWorkspace 身份与根，以及精确预算策略。所有者必须在整个 run 保留同一个 binding：本包无法识别被错误标为同一 run 的任意新目录。固定且不可变的 coordinator claim 会拒绝对同一根的接管。

预算根与每个 agent 的审计根分开，不会填充模型可见 workspace、笔记、HumanView 或导出。可信恢复只使用有界的公开 FileWorkspace 方法，包括新的 scoped view，以免意外耗尽单个 view 的读取配额；文件系统、配额和 symlink 保护仍由既有 workspace 负责。

一个拥有者 asyncio loop 可以并发运行不同 lane，每个 lane 只有一次活动执行。短暂的共享 ledger 锁覆盖 admission/settlement 持久化和既有公共 RequestBudget 投影，不覆盖回调。精确请求字节在 reservation 前私有持久化，admission 在进入回调前持久化。不退款、不重复预留或结算、不重发。

全部持久操作先按账本顺序重放，**然后**把未解决的 admission 归类为 unknown，从而保留 A/B 交错关系。依据已报告用量停止并不是账单上限。缺失用量不会被当作零；原 RequestBudget 的不确定性语义不变。

任何不确定的 journal 写入都会冻结该 journal 并阻止后续 admission；cleanup 不能在尚未确认的序号后追加分叉。剩余生命周期或结算缺口必须明确标为不确定；其他已准入 lane 的结算仍可记录。不可变制品不会被删除或回滚。

## Deadline、取消与激活

必需的 `DecisionLease` 绑定 scope、attempt、decision、incarnation、原始绝对 deadline、每次 completion 上限、revision/generation 及明确的 clock domain。一次性身份阻止替换重试、deadline 或 plan；已完成请求的重复提交只返回 `MockCompletedReference`，不会产生新的可用笔记。

所有 leaf/merge 共享整个 decision 的 deadline。同步编译、归档、解析和 fsync 用时计入预算；I/O 后检查会阻止后续工作。completion 计时从回调入口持久化一直覆盖到摘要验证。

Retirement 在取消子任务前推进 generation。cleanup 只等待配置中的短暂有界宽限期；吞掉取消的子任务会被隔离。即使 cleanup 中发生第二次父任务取消，也会禁止后续 admission 并继续跟踪该子任务。迟到结果只能追加审计证据，不能再次结算、退款、merge、激活或分发。`pending_retired_callbacks` 和有界的 `drain_retired()` 暴露这个本地清理状态。可信的同步阻塞代码不会被抢占；进程或 loop 关闭后，不能保证将来的迟到结果会归档。

持久 candidate 不等于 activation。无 await 的新鲜度检查与指针切换构成本地模拟的逻辑激活。activation 收据及 `decision_settled` 各自都需要 fsync 和 I/O 后新鲜度检查，之后才能返回。越过任一 deadline 都会使该次执行失效，结果不再可用；已经写入的物理事实仍保留。decision-settled 事实表示模拟计算完成，不表示调用者实际收到、动作已经分发或生产模型已经交付。

`inspect_mock_journal_read_only(binding, audit_workspaces)` 验证严格 schema、链接、链及记录中的同一时钟证据，只返回审计预算和生命周期证据。它不把旧单调时钟与新进程时钟比较，不写入、不恢复回调、不返回可用笔记，也不提升 candidate。即使整条链已完整结算，恢复时仍是 **return-unconfirmed**。

## 验证范围

每个返回的制品和收据永久标为 `local_mock`；真实模型交付、原生图片交付、语义保真和生产可用性均为 false。精确的机械字节、完整的本地收据链接以及解析成功都不证明真实模型理解。原生续接仍被拒绝。

这里不证明真实 provider 的 90/120 秒性能、Task5 游戏能力、完整安装包、Godot/图形验收或跨 attempt 生产复用。有限默认值可能拒绝 150/1,350 帧历史；规范上限没有提高。精确测试以原有哈希绑定的 G3 实现与审查报告为准。
