import asyncio
import multiprocessing
import random
import re
import os
import time
from copy import deepcopy
from pathlib import Path

from .cooperative_domain import reject, validate_plan, validate_result


def fight(plan):
    from ..combat_settlement.engine import pve_fight

    validate_plan(plan)
    report, winner, statuses = asyncio.run(pve_fight(list(plan["players"]), [deepcopy(plan["enemy"])], type_in=1,
                                                   random_source=random.Random(plan["seed"]), player_data_by_id=deepcopy(plan["players"]),
                                                   monster_data_by_index={0: deepcopy(plan["monster_input"])}))
    states = {}
    for row in statuses:
        for value in row.values():
            if value.get("team_id") != 0:
                continue
            uid = str(value["user_id"])
            if uid not in plan["players"]:
                if uid == "0":  # Engine-owned summons use bot_id, not a player.
                    continue
                reject("battle_state_invalid", uid)
            if uid in states:
                reject("battle_state_invalid", uid)
            states[uid] = {key: value[key] for key in ("hp", "mp")}
    lines = [str(line["data"]["content"]) if isinstance(line, dict) else str(line) for line in report]
    rounds = max((int(value) for line in lines for value in re.findall(r"第([0-9]+)回合", line)), default=0)
    result = {"plan_hash": plan["plan_hash"], "winner": winner, "states": states, "rounds": rounds,
              "report": [line[:600] for line in lines[:100]], "report_truncated": len(lines) > 100 or any(len(line) > 600 for line in lines[:100])}
    validate_result(plan, result)
    return result


def _child(connection, plan):
    try:
        import resource

        resource.setrlimit(resource.RLIMIT_CPU, (5, 6))
        connection.send((True, fight(plan)))
    except Exception as exc:
        connection.send((False, type(exc).__name__))
    finally:
        connection.close()


class CooperativeBattle:
    def __call__(self, plan):
        # A synchronous engine cannot be stopped by asyncio.wait_for. Bound it
        # in a disposable worker and join before relinquishing execution rights.
        context = multiprocessing.get_context("spawn")
        reader, writer = context.Pipe(duplex=False)
        process = context.Process(target=_child, args=(writer, plan), daemon=True)
        try:
            process.start()
            writer.close()
            deadline = time.monotonic() + 6
            while not reader.poll(0.05):
                if time.monotonic() >= deadline:
                    raise TimeoutError("cooperative battle exceeded its time budget")
                # Android reserves a large virtual address space at low RSS;
                # RLIMIT_AS crashes its loader. Bound resident memory instead.
                try:
                    resident = int(Path(f"/proc/{process.pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
                except FileNotFoundError:
                    resident = 0
                if resident > 384 * 1024**2:
                    raise MemoryError("cooperative battle exceeded its resident memory budget")
            success, result = reader.recv()
            if not success:
                raise RuntimeError(f"cooperative battle worker failed: {result}")
            return result
        finally:
            if process.pid is not None:
                if process.is_alive():
                    process.terminate()
                process.join(0.5)
                if process.is_alive():
                    process.kill()
                    process.join()
                process.close()
            reader.close()
            writer.close()
