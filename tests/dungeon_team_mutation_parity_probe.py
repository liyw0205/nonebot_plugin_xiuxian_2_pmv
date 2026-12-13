"""Run dungeon mutation parameter cases against one isolated source tree."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import patch

from tests import parameter_probe
from tests.command_probe import isolate_source


TEAM_STATE_TABLES = (
    "teams",
    "dungeon_team_members",
    "dungeon_team_invites",
    "dungeon_team_operations",
    "dungeon_team_exit_operations",
    "team_cd",
    "player_dungeon_status",
)
DATABASE_AUDIT_CLOCK_COLUMNS = {
    "dungeon_team_operations": {"created_at"},
    "dungeon_team_exit_operations": {"created_at"},
    "dungeon_team_invites": {"consumed_at"},
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", required=True)
    options, remaining = parser.parse_known_args()

    parameter_probe.isolate_source = lambda: isolate_source(options.source_root)
    original_command = parameter_probe.Probe.command

    async def command_with_state(self, *args, **kwargs):
        from nonebot_plugin_xiuxian_2.features.dungeon.presentation import dungeon_commands as module
        from nonebot_plugin_xiuxian_2.infrastructure.clock import SystemClock

        if isinstance(module.runtime_clock, SystemClock):
            fixed_clock = SimpleNamespace(now=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc))
            with patch.object(module, "runtime_clock", fixed_clock):
                reply = await original_command(self, *args, **kwargs)
        else:
            reply = await original_command(self, *args, **kwargs)
        database = self.context.paths.player_db
        available = {
            row[0]
            for row in self.rows(database, "SELECT name FROM sqlite_master WHERE type='table'")
        }
        team_state = {}
        with sqlite3.connect(database) as connection:
            for table in TEAM_STATE_TABLES:
                if table not in available:
                    continue
                cursor = connection.execute(f'SELECT * FROM "{table}" ORDER BY rowid')
                columns = [column[0] for column in cursor.description]
                audit_columns = DATABASE_AUDIT_CLOCK_COLUMNS.get(table, set())
                rows = []
                for values in cursor.fetchall():
                    row = dict(zip(columns, values))
                    for column in audit_columns:
                        if row.get(column) is not None:
                            row[column] = "<database-clock>"
                    rows.append(row)
                team_state[table] = rows
        self.calls[-1]["team_state"] = team_state
        return reply

    parameter_probe.Probe.command = command_with_state
    sys.argv = [sys.argv[0], *remaining]
    parameter_probe.main()


if __name__ == "__main__":
    main()
