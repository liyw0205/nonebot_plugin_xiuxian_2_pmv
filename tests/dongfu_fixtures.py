"""Cave dwelling feature tests."""

from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork, OutboxStore
from nonebot_plugin_xiuxian_2.features.dongfu.migrations import apply_dongfu_operations


def install_operation_schema(database):
    with DatabaseUnitOfWork(database) as uow:
        apply_dongfu_operations(uow)
        OutboxStore().ensure_schema(uow)
