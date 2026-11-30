# AgentArk 改编组件的声明范围

[English](COMPONENT_SCOPE.md) | 简体中文

随附的 [LICENSE](LICENSE) 和 [NOTICE](NOTICE) 适用于 [UPSTREAM.md](UPSTREAM.md) 所标明的有限 AgentArk SimpleAgent 改编。它们是按原字节保留的上游文件，**不负责选择、改变或声明**整个 Godot wrapper、其他组件、引擎或任务包的许可证。

UPSTREAM.md 按原字节保留，记录**最初纯上下文阶段的历史改编来源**。其中“没有 executor、持久化或原生 runner”等表述只描述早期的纯改编，不代表当前 `agentark_godot.context` 命名空间中的每个模块。

后续 G3/G4 请求编排、持久 journal、缓存激活、normalization 集成、原生 bridge/coordinator 和 ContextHarness 接线由本 Godot 项目本地实现。它们在注明的位置复用已标注来源的可移植类型与有界规划概念；既不声称复制了上游执行系统，也不声称整个包都只处理惰性数据。AgentArk、ArkArena 与本 Godot 项目之间的来源链及改编历史记录在保留的上游 NOTICE 和项目来源说明中，没有编造上游版权所有者行。

这些文件作为 package data 安装在 `agentark_godot/_notices/agentark_simple_context/`，不需要仓库 checkout，即可通过 `importlib.resources.files('agentark_godot')` 读取。

[中文来源译文](UPSTREAM.zh-CN.md) 仅供参考。未经修改的英文 UPSTREAM.md、LICENSE 和 NOTICE 仍是原始记录；译文不替代或修改许可证与署名要求。
