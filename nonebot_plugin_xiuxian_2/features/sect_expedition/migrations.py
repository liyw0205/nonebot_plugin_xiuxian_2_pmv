"""宗门远征迁移：全部存放在 game_db（user_xiuxian、sects 同库）。"""

from __future__ import annotations

from ...infrastructure.database import DatabaseUnitOfWork


def apply_sect_expeditions(uow: DatabaseUnitOfWork) -> None:
    uow.execute("""CREATE TABLE IF NOT EXISTS sect_expeditions(
        trial_id TEXT PRIMARY KEY,
        sect_id INTEGER NOT NULL,
        leader_id TEXT NOT NULL,
        stage TEXT NOT NULL CHECK(stage IN ('preparing','running','settled','failed','cancelled')),
        chapter INTEGER NOT NULL DEFAULT 1,
        max_chapters INTEGER NOT NULL DEFAULT 3,
        version INTEGER NOT NULL DEFAULT 1,
        seed INTEGER NOT NULL,
        plan_json TEXT NOT NULL,
        result_json TEXT NOT NULL DEFAULT '{}',
        scene TEXT NOT NULL DEFAULT '',
        created_at REAL NOT NULL,
        updated_at REAL NOT NULL,
        deadline REAL NOT NULL DEFAULT 0)""")
    # 每个宗门同一时刻最多一场进行中的远征；数据库部分唯一索引兜底并发 start。
    uow.execute("""CREATE UNIQUE INDEX IF NOT EXISTS sect_expedition_active_sect
        ON sect_expeditions(sect_id) WHERE stage IN ('preparing','running')""")
    uow.execute("""CREATE INDEX IF NOT EXISTS sect_expedition_sect_created
        ON sect_expeditions(sect_id, created_at DESC)""")

    uow.execute("""CREATE TABLE IF NOT EXISTS sect_expedition_members(
        trial_id TEXT NOT NULL,
        user_id TEXT NOT NULL,
        joined_at REAL NOT NULL,
        ready INTEGER NOT NULL DEFAULT 0,
        withdrawn INTEGER NOT NULL DEFAULT 0,
        reward_json TEXT NOT NULL DEFAULT '{}',
        PRIMARY KEY(trial_id, user_id))""")
    uow.execute("""CREATE INDEX IF NOT EXISTS sect_expedition_member_user
        ON sect_expedition_members(user_id, trial_id)""")

    uow.execute("""CREATE TABLE IF NOT EXISTS sect_expedition_operations(
        operation_id TEXT PRIMARY KEY,
        payload_hash TEXT NOT NULL,
        result_json TEXT NOT NULL,
        created_at REAL NOT NULL)""")

    # 每关结算与战报行：保证「每关只结算一次」和战报分页持久化。
    uow.execute("""CREATE TABLE IF NOT EXISTS sect_expedition_reports(
        trial_id TEXT NOT NULL,
        chapter INTEGER NOT NULL,
        row_index INTEGER NOT NULL DEFAULT 0,
        kind TEXT NOT NULL DEFAULT 'battle',
        content TEXT NOT NULL DEFAULT '',
        result_json TEXT NOT NULL DEFAULT '{}',
        created_at REAL NOT NULL,
        PRIMARY KEY(trial_id, chapter, row_index))""")


__all__ = ["apply_sect_expeditions"]
