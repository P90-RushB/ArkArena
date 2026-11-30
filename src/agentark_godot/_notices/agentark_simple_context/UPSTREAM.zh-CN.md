# 有限的 AgentArk SimpleAgent 改编

[English original](UPSTREAM.md) | 简体中文参考译文 · [组件范围](COMPONENT_SCOPE.zh-CN.md)

本文是历史来源说明的参考译文。英文 UPSTREAM.md、LICENSE 和 NOTICE 按原字节保留；译文不替代原记录、许可证或署名要求。下文的目录、阶段与能力表述描述最初改编，不是当前整个 SDK 的导入说明或能力声明。

显式启用的 `python/src/agentark_godot/context/` 纯上下文包有限改编自 AgentArk SimpleAgent，并非全部原创。参考 checkout 仅以只读方式检查；未导入 Unity/OpenAI 依赖、SimpleRuntime、provider、持久 store 或模型 runner。

## 固定来源与来源链

- 仓库：https://github.com/P90-RushB/AgentArk
- Commit：`155b8e6be8cc533c13bdf101c18e65baf3cb8401`
- AgentArk SimpleAgent 自身声明：其独立上下文运行时、消息类型/编码、模型适配器与受控文件工具 registry，经许可改编自 Apache-2.0 ArkArena Python SDK（`P90-RushB/ArkArena`、`ark_arena.harness`）。完整上游 NOTICE 在本目录原样保留，包括所参考项目的说明。
- 上游源码具有 Apache-2.0 SPDX 头；`types.py` 另有 ArkArena 改编许可说明。检查过的两个源文件都没有独立的版权所有者行，本项目没有编造或移除该行。完整上游 LICENSE（包括附录）原样保留。

| 上游路径 | SHA-256 | 本地改编 |
|---|---|---|
| `src/agent_ark/agent/simple_agent/types.py` | `913922aab6075eddf0572ef5dd29bea968cd0b18ca26419f71ae44f3ed410b52` | `context/types.py`：不可变、可移植的文本/图片/消息/工具结构与验证概念；增加有范围的证据身份、selector/import/current 类型、上限及严格历史闭合。未复制原生 replay 状态。 |
| `src/agent_ark/agent/simple_agent/compaction.py` | `8cb1ca69246b5e4309e8778ec252651c6e35c97d51ccf73f778a454a622ed1d7` | `context/planning.py`：Unicode 左闭右开切片/哈希来源信息，以及结构优先、有界的 `pack_atoms` 算法，包括非单调 token 计数器注意事项。增加明确的说明文字分组、所选来源覆盖检查、完整 leaf/merge/final envelope、资源上限及惰性历史投影。 |
| `LICENSE` | `d81c9e499441a57509607feea231401bd01a800e88c0c33f3cd224c781e4dc40` | `LICENSE`，未修改 |
| `NOTICE` | `35d60f9b78b37c38fdd383f1be71b8cb05dc2a4d47a6c39d9b794d425646eeb5` | `NOTICE`，未修改 |

## 有意保留的差异

- 这是纯数据、显式启用的包，不替代 harness 或运行时。该阶段没有执行回调、admission、持久化、activation、provider sidecar、原生 continuation replay、默认值/schema/版本迁移或动作路径。
- 可信的显式 manifest 取代根据档案位置推断或解析提示词。同样的字节出现在不同事件身份时，仍是不同事件。
- 输出预留、输入估算、总估算、Unicode 文本、UTF-8、可移植 base64 编码、图片/原始字节、工具和 wrapper 分别使用独立预算。
- 完整来源哈希/身份是有界的**内存审计来源信息**，不是模型可见文本。简短来源标签、每条原始已选图片说明、图片和文本片段仍对模型可见。此区分不声称实现了持久或私有审计 store。
- 最初阶段明确不支持原生/工具续接作为当前输入。原始模型笔记继续标为笔记，不能成为环境事实。
- 只有一个有界 leaf 层和至多一次 merge，不使用递归摘要。每个预期笔记都有明确的上限；真实输出之后仍须检查交付、有效性、缩减和最终精确容量。
- 未复制已接收输出的模型摘要事务或重试实现。

## 测试来源

新的 `python/tests/test_context_*.py` 用例是本地测试，来自审查过的 Godot D2 不变量及检查过的上游 compaction/type 行为，不是逐字复制上游测试。算法 probe 有意覆盖上游的 Unicode、图片不可拆分、结构优先打包和非单调计数器情形。独立审查文件由 reviewer 负责。

`test_context_failed_fixture.py` 使用原始失败 Godot 请求的保留副本，绑定固定 SHA-256 和可信的位置来源 manifest。自然语言说明不会被解释为 authority。它只测试机械性的纯规划，不测试语义摘要、真实模型交付、provider 容量或 Task5 成功。
