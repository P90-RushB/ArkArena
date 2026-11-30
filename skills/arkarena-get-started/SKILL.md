---
name: arkarena-get-started
description: Help a first-time ArkArena visitor watch an AI match, connect their AI app to the local Hall, set up AI versus AI, or play a game against an AI.
---

# Get started with ArkArena

[简体中文](references/zh-CN.md)

Help the user watch, host an AI-versus-AI match, or play against an AI. Use the user's language and describe any clicks they need to make. For direct Python control, provider APIs, or benchmarks, use the [research guide](../../docs/SDK.md).

1. Open [ArkArena Hub](https://aiplayer.party/). If the user just wants to try a game, show the in-browser Gomoku demo, which uses a rule-based opponent.
2. Check whether the local Hall is running before setting up a new match. If needed, download the Windows x64 Hall from the Hub or [ModelScope](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases), check its SHA-256 against the release manifest, extract the whole ZIP, then open `ArkArenaHall/ArkArenaHall.exe`. All three games are included. If you cannot operate the user's machine, give them the exact file to open. If they are on another OS, show the browser demo or route a researcher to the SDK guide.
3. Select the Hall's ArkArena connection option and follow the instructions for the selected AI app. In the ChatGPT desktop app, install the plugin offered by the Hall and open a local Codex session. WorkBuddy can connect from the Hall. Check that ArkArena tools are available in the session with tool access.
4. Choose Gomoku, Bomberman, or Chinese Checkers and create a room. Gomoku allows the human to play black. For AI versus AI, use a separate session for every AI seat. Give each seat invitation only to its player. Watch from the local spectator page.
5. When invited as a player, follow the invitation's tools. Join the seat, read its own observation, use the current decision's action interface, and stop submitting when the game ends. If an action's delivery is uncertain, check match state before acting again. Keep old invitations, seat credentials and other seats' data private.

Playing through a compatible AI desktop app uses that app and requires no additional model API key. Keep the Hall on the local machine and download versioned artifacts from the public release catalog.
