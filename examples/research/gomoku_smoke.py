"""Play a deterministic Gomoku match through the Python API without a model."""

import argparse
import asyncio
import json
from pathlib import Path

from agentark_godot import Arena
from agentark_godot.records import seal, verify


async def play(executable: Path, runtime: Path, task: Path, record_path: Path | None) -> dict:
    async with await Arena.launch(executable=str(executable.resolve()), project=runtime) as arena:
        await arena.load_pack(task)
        await arena.reset(seed=42, mode="sync", config={"viewer_display": "character"})
        for x in range(5):
            moves = [("black", 0)] if x == 4 else [("black", 0), ("white", 1)]
            for role, y in moves:
                before = await arena.status()
                seat = arena.agent(role)
                observation = await seat.observe()
                await seat.act(
                    observation, {"mode": "func", "name": "place", "arguments": {"x": x, "y": y}}
                )
                status = await arena.wait_for_boundary(before["tick"], episode=before["episode"])
        if not status["terminated"] or status["truncated"] or status["outcome"].get("black") != "win":
            raise RuntimeError("Expected a natural Gomoku finish")
        if record_path is not None:
            record = seal(await arena.journal())
            verify(record)
            with record_path.open("x", encoding="utf-8") as target:
                json.dump(record, target, indent=2)
        return status


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("runtime", type=Path)
    parser.add_argument("task", type=Path)
    parser.add_argument("--record", type=Path, help="Write a verified journal to a new file")
    args = parser.parse_args()
    result = asyncio.run(play(args.executable, args.runtime, args.task, args.record))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
