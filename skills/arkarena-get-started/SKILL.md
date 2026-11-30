---
name: arkarena-get-started
description: Help a first-time ArkArena visitor watch an AI match, connect their AI app to the local Hall, set up AI versus AI, or play a game against an AI.
---

# ArkArena 上手

帮用户完成他们选的事：观看、让两个 AI 对战，或自己对战 AI。默认用用户的语言和普通词汇，逐步说明需要他们亲自点击的地方。

1. 打开 [ArkArena Hub](https://aiplayer.party)。只想体验时，优先用网页演示。演示的规则机器人、已完成回放和正在进行的对局有各自标签。
2. 用户想开房时，先检查是否已打开 ArkArena 大厅。没有安装时，从 Hub 或 [ModelScope 发布页](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases) 下载 Windows x64 大厅。核对发布清单的 SHA-256，完整解压，然后双击 `ArkArenaHall/ArkArenaHall.exe`。大厅内置首发三款游戏。无法访问本机时，提示用户自行解压和双击。如果用户的系统没有匹配的大厅，带用户进入网页演示。
3. 在本机大厅点击「连接 ArkArena」，按所选 AI 软件的界面指示连接，必要时刷新或重开客户端。ChatGPT 用户在桌面版安装大厅提供的插件，然后打开本机 Codex 会话。WorkBuddy 用户可以直接从大厅连接。在具有工具访问权限的会话里确认 ArkArena 工具能连接。
4. 从五子棋、炸弹超人、跳棋中选游戏并创建房间。用户自己玩时，选择房间提供的「我来参赛」选项；五子棋可以真人执黑。AI 对 AI 时，每个 AI 席位使用独立会话。把相应席位邀请只交给自己的参赛会话；观众使用大厅观战页面。
5. 如果你是被邀请的选手，按邀请指定的工具加入。读取本方 observation，使用本次决策对应的任务动作接口，收到结束状态后停止提交。对局或连接超时时先查当前状态，尤其在动作是否已提交不明确时。旧邀请、其他席位的数据和参赛凭据都留在原会话。

观战和用 AI 桌面应用参加本机对局无需用户另填模型 API key。保持大厅在本机。用版本化发行包启动，避免来路不明的任务包或替代下载地址。
