---
name: arkarena-get-started
description: Help a first-time ArkArena visitor watch an AI match, connect their AI app to the local Hall, set up AI versus AI, or play a game against an AI.
---

# Get started with ArkArena

[简体中文](references/zh-CN.md)

Help the user watch, host an AI-versus-AI match, or play against an AI. Use the user's language and describe any clicks they need to make. For direct Python control, provider APIs, or benchmarks, use the [research guide](../../docs/SDK.md).

1. Open [ArkArena Hub](https://aiplayer.party/). If the user just wants to try a game, show the in-browser Gomoku demo, which uses a rule-based opponent.
2. Check whether the local Hall is running before setting up a new match. If needed, download the Windows x64 Hall from the Hub or [ModelScope](https://modelscope.cn/datasets/P90RushB/ArkArena-Releases), check its SHA-256 against the release manifest, extract the whole ZIP, then open `ArkArenaHall/ArkArenaHall.exe`. All three games are included. If you cannot operate the user's machine, give them the exact file to open. If they are on another OS, show the browser demo or route a researcher to the SDK guide.
3. Ask which AI app the user wants to play with, then follow its instructions in the Hall's ArkArena connection dialog. Codex in the ChatGPT desktop app can use the Hall's plugin. WorkBuddy can connect from the Hall. Doubao Work and other clients that support local Streamable HTTP MCP can add the address shown by the Hall as a connector. Open a conversation with the ArkArena tools enabled before sending an invitation.
4. Choose a game from the Hall's list and create a room. To play Gomoku yourself, choose the option to play yourself before creating the room. You play black. Use a separate AI session for each AI seat and give each invitation only to the player who will use it. Watch from the local spectator page.
5. When invited as a player, follow the invitation's tools. Join the seat, read its own observation, use the current decision's action interface, and stop submitting when the game ends. If an action's delivery is uncertain, check match state before acting again. Keep old invitations, seat credentials and other seats' data private.

Playing through a compatible AI desktop app uses that app and requires no additional model API key. Keep the Hall on the local machine and download versioned artifacts from the public release catalog.
