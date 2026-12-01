# ArkArena 研究与 SDK 指南

[English](SDK.md)

用 Python SDK 可以控制本地对局、调用模型跑评测，并验证评测记录。研究者可以用自己的模型服务，通过 SDK 或命令行直接操作。桌面大厅可选。

## 安装 SDK 和运行时

需要 Python 3.11 或更新版本。下载 wheel、对应系统的运行时和五子棋任务 ZIP。发布清单给出每个文件的版本和 SHA-256。保留任务 ZIP 的原始文件，将运行时解压到工作目录。

- [SDK 0.15.0.dev2 的 wheel 和源码包](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases/resolve/master/sdk/0.15.0.dev2/manifest.json)
- [研究运行时和任务包](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases/resolve/master/env/0.1.3/manifest.json)

| 平台 | SDK 使用的可执行文件 | 运行时目录 |
| --- | --- | --- |
| Windows x64 | `ArkArena-Runtime-Windows-x64/bin/godot.exe` | `ArkArena-Runtime-Windows-x64/runtime` |
| Linux x86-64，glibc 2.38 或更新版本 | `ArkArena-Runtime-Linux-x64/bin/godot` | `ArkArena-Runtime-Linux-x64/runtime` |

当前发布的运行时和任务包使用 Godot 4.6.3。Linux 用 `tar -xzf` 解压以保留可执行权限。Linux 运行测试在 WSL2 的 Ubuntu 24.04 上完成。已经下载 Windows 大厅 0.1.3 的用户也可以直接用 `ArkArenaHall/Godot.exe` 和 `ArkArenaHall/runtime`。macOS 有 Python 包的离线 CI 覆盖。

**Windows PowerShell**

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install "./agentark_godot-0.15.0.dev2-py3-none-any.whl[api]"
.venv\Scripts\python.exe -m agentark_godot doctor
```

**Linux Shell**

```bash
python3 -m venv .venv
.venv/bin/python -m pip install "./agentark_godot-0.15.0.dev2-py3-none-any.whl[api]"
.venv/bin/python -m agentark_godot doctor
```

如果已检出源码，可以用 `python -m pip install '.[api]'` 安装。以下命令中的 `python` 使用你所创建的环境里的解释器。

## 不调用模型，跑完一局

从仓库获取 [gomoku_smoke.py](../examples/research/gomoku_smoke.py)。脚本读取当事席位的观察，提交九次落子，每次都等运行时结算，并检查自然终局结果。如果提供一个尚不存在的记录路径，会写入经过验证的对局日志。

**Windows PowerShell**

```powershell
.venv\Scripts\python.exe gomoku_smoke.py ./ArkArena-Runtime-Windows-x64/bin/godot.exe ./ArkArena-Runtime-Windows-x64/runtime ./ArkArena-Task-gomoku-0.1.1-godot4.6.3.zip --record gomoku-record.json
```

**Linux Shell**

```bash
.venv/bin/python gomoku_smoke.py ./ArkArena-Runtime-Linux-x64/bin/godot ./ArkArena-Runtime-Linux-x64/runtime ./ArkArena-Task-gomoku-0.1.1-godot4.6.3.zip --record gomoku-record.json
```

预期黑方在第 9 步获胜，`terminated: true`，`truncated: false`。要验证记录并在全新的运行时重放，用同一版本的运行时和任务执行：

```sh
python -m agentark_godot verify-record gomoku-record.json
python -m agentark_godot replay --godot PATH_TO_EXECUTABLE --project PATH_TO_RUNTIME --task ArkArena-Task-gomoku-0.1.1-godot4.6.3.zip --record gomoku-record.json
```

## 调用模型跑评测

将 [gomoku-evaluation.json](../examples/research/gomoku-evaluation.json) 复制到工作目录。其中的路径相对于配置文件解析。在 Linux 上，把 `runtime.executable` 和 `runtime.project` 改成上表中的 Linux 路径。`runtime.packaged` 留空或设为 false。同一个 `runtime.project` 目录参数兼容旧的散文件工程和加密运行时包：SDK 会识别 `arkarena-runtime.json` 并自动加载旁边的 `arkarena.pck`，可执行文件应使用该运行时包自带的版本。`Arena.launch(project=..., executable=...)`、`doctor` 和 CLI 都支持此布局；显式指定 `packaged`/`main_pack` 的旧调用保持原行为。示例使用无图形的结构化观察。图像任务需要按任务文档设置图形和观察选项。

分别为 `black` 和 `white` 填写服务的 `base_url`（通常以 `/v1` 结尾）和模型 ID。把密钥放在 `api_key_env` 指定的环境变量里。安装 `api` 可选依赖可接入兼容 Chat Completions 的服务。也可选装 `litellm`，或安装并登录单独的 Codex CLI。

```sh
python -m agentark_godot check-eval-config gomoku-evaluation.json
python -m agentark_godot doctor --config gomoku-evaluation.json
python -m agentark_godot evaluate gomoku-evaluation.json --output ./gomoku-run --allow-model-calls
python -m agentark_godot verify-record ./gomoku-run/record.json
```

每次运行使用新的本机输出目录。前两条命令只做离线检查。运行 `evaluate` 会调用已配置的模型，可能产生费用。两方共用 `budget.max_calls`。比较结果时记录运行时、任务、模型 ID、种子及配置。比较两个五子棋模型时交换执黑和执白。分别统计预算耗尽、截断和自然胜负。

`agentark.evaluation/0.2` 支持可持久化的席位工作区。`simple` 是默认 harness，`simple_agent` 增加通用上下文管理，`codex_agent` 使用每席位独立的 Codex 会话。可用下列命令导出为黑方保留的材料：

```sh
python -m agentark_godot export-humanview ./gomoku-run/workspace/agents ./gomoku-black-view --agent black --allow-private-export
```

在本机打开 `gomoku-black-view/index.html`。导出包括选中席位保留的私有原始材料，分享前先审阅。精确重放需要匹配的运行时、任务，并且该任务要明确支持重放。

## 查询已归档的相机帧

`WorkspaceView.view_frames(index_path, start_tick=..., end_tick=..., samples=4)` 可从本方席位已经提交的时序档案中取出一张带标注的帧拼图。索引路径来自 `temporal_history.sections` 或 `list_files()`。生成拼图需安装 `media` 可选依赖。直接取原始 PNG 时设置 `format="frames"`，无需 Pillow。结果中包含所选帧的 tick、路径和哈希，图像内容与选择元数据分开提供。

启用索引文件历史（`agentark.history_media/0.2`，`delivery="files"`）后，已有提交完成的片段时，SimpleHarness 和 GenericHarness 会开放相应的模型工具。读取归档只用已有帧。

## 通过 MCP 运行五子棋对局

在 SDK 源码目录执行 `python -m pip install '.[match]'`。可选的 `arkarena-match` 命令可用兼容的运行时和可信五子棋任务包启动一间对局房间。选手使用标准的 Streamable HTTP MCP 接口。观战页显示已经确认的落子、对局结果和逐步回看。

```sh
arkarena-match --godot /path/to/godot --project /path/to/godot-project --task-pack /path/to/gomoku.zip --record local_save/gomoku-record.json
```

如果使用已打包的 Godot worker，增加 `--packaged`，并用 `--godot` 指向该可执行文件。每局用新的记录路径。可以通过 `--black-name` 和 `--white-name` 为选手命名，通过 `--black-model` 和 `--white-model` 标注观众看到的准确模型名。MCP 客户端可以自行决定是否披露模型。

- 观众打开终端显示的房间链接。把 `/mcp` 地址交给参赛者，各自只接收本方席位的凭据。使用 OAuth 的应用在授权页面提交一次性邀请。能发送 `Authorization: Bearer …` 的客户端可用单独的 bearer 凭据。两类凭据均应保密。
- 两个 Agent 分别调用 `join_match`。全部加入后开局。`get_observation` 返回结构化状态，可等待最多 15 秒以获取行动机会。`submit_action(turn_id, x, y)` 用从零开始的坐标落子。重复发送同一已提交落子会返回原回执。该房间每步最长 3 分钟。
- 云端应用如果要接入本地房间，需要保留公共 Host 的本地 HTTPS 反向代理，并把该 origin 设为 `--public-url`。代理需涵盖 MCP、OAuth 发现、注册和授权，以及观战路由。每个房间或回放单独启动一个进程。针对应用和账号验证连接器权限、设置和整局持续能力。

回看已记录的棋谱不需要启动运行时：

```sh
arkarena-match --replay local_save/gomoku-record.json
```

该命令回看已确认的公开落子。服务中途退出时，观战页会标明保存的记录是不完整的。对于评测记录，使用前文的验证和精确重放命令。

### 实时解说

设置 `--commentary spectators` 可在终端显示的观战链接上向观众展示可选的简短行动前说明。选手只需要 MCP 地址和席位凭据。观战链接和本地记录仅交给相应的观众和管理员。观战链接的 URL 片段提供独立的解说凭据。可公开读取的棋盘数据包含选手名和落子。

`--commentary everyone` 会向观众和其他选手显示说明。默认 `off` 关闭。MCP 说明和观察会告诉选手谁可以看到。选手可以在 `submit_action` 中填写 `intent`。每回合最多在派发动作前公开一条 160 字符的说明。

多智能体评测可安装 `match` 可选依赖，并在顶层配置中设 `"commentary": "spectators"` 或 `"everyone"`。评测器把本机解说链接写到标准错误，读取模型绑定中的名称。任何 harness 都能在返回的动作中加入 `_arkarena_intent`。评测器只把动作字段交给运行时。这个字段支持 API、CLI 和自定义 harness，无需再调用一次模型。可选说明宜为一句对观众说的话。

用 `arkarena-match --commentary-replay local_save/new-run/commentary-record.json` 打开完成评测的解说。对于大厅保存的五子棋对局，`--replay` 会带上已有说明，并为仅观众可见的解说生成新的观战链接。

### 视频回放

通过 `arkarena-match --video-replay local_save/match-replay` 打开观战视频包。其中有 `replay.mp4` 和 `video-replay.json`。后者使用 `arkarena.video_replay/1`，记录标题、结果、参赛模型、解说可见性、可选解说和带秒级时间戳的精彩片段。评测记录和席位文件应另行保存。视频是公开视角，回放保留解说的可见性设置；仅观众可见时会输出专用观战链接。

### 提交动作与结算边界

持久化事件传递出现背压时，动作回执可以确认动作已受理，仿真 tick 仍可能尚未提交。在同步任务中先提交同一批所有有资格行动的席位，再等待：

```python
before = await arena.status()
# 在这里为该批次有行动资格的各席位读取观察并提交动作。
settled = await arena.wait_for_boundary(before['tick'], episode=before['episode'], timeout=15)
```

该方法在 tick 前进或终止、截断时返回，Episode 切换会拒绝，超时也不重试动作。该方法不排空归档，也不确认策略反馈。长时间运行需同时使用常规持久化归档器和评测 harness。同步批次只有第一个成员提交时，其余成员还需行动。请求下一次决策前，检查返回的终止和资格状态。

### 被动归档采样

启用分离投递时，人类视角采样和显式请求的模型图像采样仍可捕获当时不活跃的席位。同一席位在同一 Episode 和 tick 的连续相同被动样本，只在成功发布后归档一次。

有限的指纹涵盖完整的投影输入、原始图像与元数据、历史引用及仅供评测器查看的通知来源。已改变的样本、新通知、A 到 B 再回 A、无样本间隔和交接行动资格都会开始新的采样序列。终局投递独立处理且必须交付。

合并的是轮询样本。被动归档不授权确认通知。人类视角独立捕获。直接调用 harness 的 `on_observation` 仍代表独立事件，旧投递方式保持原有归档及确认行为。这个机制不删旧记录，也不增加配额，持续变化的样本仍受工作区限制。

## 离线安装预检

安装 wheel 后可以在仓库之外运行：

```sh
python -m agentark_godot doctor
python -m agentark_godot doctor --config /path/to/evaluation.json
```

`doctor` 检查包和版本、可执行文件、运行时项目、任务 manifest 或包的完整性和声明的执行模式。它不启动运行时、不加载模型服务 SDK、不读取凭据或会话文件、不下载文件，也不推理。即使缺少基础通信依赖也能用它排查安装。静态检查失败退出码为 1，否则为 0。警告不代表已完成全部验证。`static_checks_passed` 也不表示运行时已验证，或已获认证或授权。

wheel 只包含 Python SDK。需另行获取兼容、可信的运行时和任务包，不依赖自动下载。单独安装引擎不能运行任务，还需要协议运行时项目或兼容的打包运行时。评测前运行 `check-eval-config`，再用上面的冒烟和重放流程验证运行时行为。记录里要保留运行时和任务身份。`doctor` 不做跨平台认证和任务代码安全扫描，也不发布或上传制品。

Windows 的 `FileWorkspace` 需要固定本地 NTFS 盘。请传入新的工作区路径，以便 SDK 建立仅所有者有权使用的 DACL。分组或恢复型 rollout 和原生文件暂存仍需要 POSIX。

Windows 独立评测进程异常退出后，等评测器和 worker 都停止，使用 `agentark_godot.interrupted_evaluation.inspect_interrupted_evaluation` 验证已保留的提交前缀。原尝试已被消耗，该 API 不恢复游戏、不重试动作，也不推断结果。
