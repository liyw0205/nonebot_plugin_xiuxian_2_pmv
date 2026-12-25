import pytest

from scripts.check_full_refactor_progress import (
    PACKAGE,
    _activity_static_help_owned,
    _sect_weekly_application_calls,
    _registered_manifest_version,
    _tower_ranking_order_owned,
    _direct_effects_feature_owned,
    _closing_adapter_contracts,
    _work_daily_reset_owned,
    _closing_enter_write_rejections_owned,
    _work_admin_reset_atomic,
)


@pytest.fixture
def query_source():
    return (PACKAGE / "adapters/nonebot/activity_queries.py").read_text(encoding="utf-8")


def test_static_help_follows_current_adapter_owner(query_source):
    assert _activity_static_help_owned(query_source)


@pytest.mark.parametrize(("old", "new"), [
    ("async def help_(", "async def missing_("),
    ('execute(bot, event, "help")', 'execute(bot, event, "info")'),
    ("Cooldown(cd_time=0)", "Cooldown(cd_time=1)"),
    ("await send_help_message(bot, event, text, **options)",
     "await handle_send(bot, event, text, **options)"),
    ('await execute(bot, event, "help")',
     'activity_application.execute()\n    await execute(bot, event, "help")'),
    ("await send(bot, event, reply, action)", 'await send(bot, event, reply, "info")'),
    ("await send(bot, event, reply, action)", "send(bot, event, reply, action)"),
    ("query_service().execute(context, action, text)",
     'query_service().execute(context, "info", text)'),
    ("await send_help_message(bot, event, text, **options)",
     'await send_help_message(bot, event, "wrong")'),
    ("if isinstance(content, TextReply) and content.reason:",
     "if isinstance(content, TextReply):"),
])
def test_static_help_rejects_broken_ownership(query_source, old, new):
    assert old in query_source
    assert not _activity_static_help_owned(query_source.replace(old, new))


def test_weekly_owner_accepts_injected_application_but_rejects_wrong_receiver():
    source = (PACKAGE / "features/sect/sect_weekly.py").read_text(encoding="utf-8")
    required = {"get_user_profile", "record_weekly_progress", "ensure_weekly_goals",
                "list_weekly_goal_rows", "weekly_rank"}
    assert required <= _sect_weekly_application_calls(source)
    changed = source.replace('meta.get("_sect_application")', 'meta.get("other_service")')
    assert "get_user_profile" not in _sect_weekly_application_calls(changed)
    assert "record_weekly_progress" not in _sect_weekly_application_calls(changed)
    changed = source.replace("application.get_user_profile(", "other.get_user_profile(")
    assert "get_user_profile" not in _sect_weekly_application_calls(changed)


@pytest.mark.parametrize(("old", "new"), [
    ("            application = application or _sect_application()\n", ""),
    ("        application = application or _sect_application()\n"
     "        rows = application.record_weekly_progress(",
     "        rows = application.record_weekly_progress("),
    ("        rows = application.record_weekly_progress(",
     "        for application in [other_service]:\n"
     "            application.record_weekly_progress()\n"
     "        rows = other_service.record_weekly_progress("),
])
def test_weekly_owner_rejects_missing_path_binding_and_rebound_receiver(old, new):
    source = (PACKAGE / "features/sect/sect_weekly.py").read_text(encoding="utf-8")
    assert old in source
    assert "record_weekly_progress" not in _sect_weekly_application_calls(source.replace(old, new, 1))


def test_manifest_version_must_be_registered_and_not_older_than_required():
    manifest = (PACKAGE / 'features/admin_asset/manifest.py').read_text(encoding='utf-8')
    plugin = (PACKAGE / 'plugin.py').read_text(encoding='utf-8')
    check = lambda m, p: _registered_manifest_version(m, p, prefix='admin_asset', minimum=13)
    assert check(manifest, plugin)
    assert not check(manifest.replace('admin_asset.014', 'admin_asset.999'), plugin)
    assert not check(manifest.replace('admin_asset.014', 'admin_asset.008'), plugin)
    assert not check(manifest, plugin.replace('Migration("admin_asset.014"', 'Migration("other.014"'))
    registration = '        Migration("admin_asset.014", "admin_batch_progress_summaries", apply_admin_batch_progress_summaries),\n'
    assert registration in plugin
    outside_catalog = plugin.replace(registration, '') + '\n_unused = ' + registration.strip().rstrip(',') + '\n'
    assert not check(manifest, outside_catalog)


@pytest.mark.parametrize(('old', 'new'), [
    ('min(50, max(0, int(limit)))', 'min(500, max(0, int(limit)))'),
    ('DESC,user_id ASC', 'ASC,user_id DESC'),
    ('LIMIT ?', 'LIMIT 500'),
    ('self._top_in_uow(uow, field, limit)', 'self._other(uow, field, limit)'),
    ('limit = min(50, max(0, int(limit)))', 'limit = min(50, max(0, int(limit)))\n        limit = 500'),
])
def test_tower_ranking_contract_rejects_unbounded_or_unstable_queries(old, new):
    source = (PACKAGE / 'features/tower/state_repository.py').read_text(encoding='utf-8')
    assert _tower_ranking_order_owned(source)
    assert old in source
    assert not _tower_ranking_order_owned(source.replace(old, new))


def test_direct_effects_follow_feature_inheritance_and_runtime_injection():
    feature = (PACKAGE / 'features/base/direct_breakthrough_effects.py').read_text(encoding='utf-8')
    compat = (PACKAGE / 'compatibility/base_breakthrough_effects.py').read_text(encoding='utf-8')
    plugin = (PACKAGE / 'plugin.py').read_text(encoding='utf-8')
    assert _direct_effects_feature_owned(feature, compat, plugin)
    assert not _direct_effects_feature_owned(feature.replace('self.statistics.record(', 'other.record('), compat, plugin)
    assert not _direct_effects_feature_owned(feature, compat.replace('(DirectBreakthroughEffects):', '(object):'), plugin)
    assert not _direct_effects_feature_owned(feature, compat, plugin.replace('direct_breakthrough_effects=LegacyDirectBreakthroughEffects(', 'direct_breakthrough_effects=OtherEffects('))


@pytest.mark.parametrize(('key', 'old', 'new'), [
    ('local_clock', 'business_now(runtime_clock)', 'datetime.now()'),
    ('local_clock', 'started_at=_local_runtime_now().strftime(' + chr(34) + '%Y-%m-%d %H:%M:%S.%f' + chr(34) + ')', 'started_at=str(datetime.now())'),
    ('stone_alias', 'command: tuple[str, ...] = Command()', 'command: tuple[str, ...] = ()'),
    ('stone_alias', 'stone_exit=command == ("灵石出关",)', 'stone_exit=False'),
    ('stone_alias', 'stone_cost=reward.stone_cost', 'stone_cost=0'),
    ('stone_alias', 'aliases={"灵石出关"}', 'aliases={"other"}'),
])
def test_closing_adapter_contracts_reject_broken_clock_and_alias(key, old, new):
    source = (PACKAGE / 'features/buff/presentation/buff_commands.py').read_text(encoding='utf-8')
    assert all(_closing_adapter_contracts(source).values())
    assert old in source
    assert not _closing_adapter_contracts(source.replace(old, new))[key]


def test_work_reset_requires_awaited_feature_writer_and_business_parameters():
    source = (PACKAGE / 'features/work/presentation/work_commands.py').read_text(encoding='utf-8')
    assert _work_daily_reset_owned(source)
    assert not _work_daily_reset_owned(source.replace('await asyncio.to_thread(', 'asyncio.to_thread('))
    assert not _work_daily_reset_owned(source.replace('work_daily_refresh_application.reset, business_date, count',
                                                    'other.reset, business_date, count'))


@pytest.mark.parametrize('reason', [
    'closing_enter_session_write_rejected', 'closing_enter_statistics_write_rejected',
    'closing_enter_receipt_write_rejected',
])
def test_closing_enter_checks_specific_write_rejection_instead_of_old_state_changed(reason):
    source = (PACKAGE / 'features/buff/closing_enter_repository.py').read_text(encoding='utf-8')
    assert _closing_enter_write_rejections_owned(source)
    assert not _closing_enter_write_rejections_owned(source.replace(reason, 'state_changed'))


def test_closing_enter_rejection_reasons_are_bound_to_their_writes():
    source = (PACKAGE / 'features/buff/closing_enter_repository.py').read_text(encoding='utf-8')
    assert _closing_enter_write_rejections_owned(source)
    changed = source.replace('closing_enter_session_write_rejected', 'temporary_reason').replace(
        'closing_enter_statistics_write_rejected', 'closing_enter_session_write_rejected').replace(
        'temporary_reason', 'closing_enter_statistics_write_rejected')
    assert not _closing_enter_write_rejections_owned(changed)


@pytest.mark.parametrize(('old', 'new'), [
    ('immediate=True', 'immediate=False'),
    ('WHERE work_num<? OR work_num>? OR work_num IS NULL', 'WHERE work_num<?'),
    ('(reset_count, reset_count, reset_count)', '(reset_count,)'),
    ('self.ledger.finish(', 'other.finish('),
])
def test_work_admin_reset_keeps_atomic_bulk_sql_and_ledger(old, new):
    source = (PACKAGE / 'features/work/admin_refresh_reset_repository.py').read_text(encoding='utf-8')
    assert _work_admin_reset_atomic(source)
    assert old in source
    assert not _work_admin_reset_atomic(source.replace(old, new))


def test_work_settlement_contract_accepts_injected_or_owned_transaction(monkeypatch):
    from scripts import check_full_refactor_progress as progress

    progress._slice_status.cache_clear()
    assert progress._slice_status()['work']['settlement_transaction_owned']
    path = PACKAGE / 'features/work/settlement_repository.py'
    original_read = type(path).read_text

    def changed_read(self, *args, **kwargs):
        value = original_read(self, *args, **kwargs)
        return value.replace('DatabaseUnitOfWork(self.database, immediate=True)',
                             'DatabaseUnitOfWork(self.database, immediate=False)') if self == path else value

    with monkeypatch.context() as context:
        context.setattr(type(path), 'read_text', changed_read)
        progress._slice_status.cache_clear()
        assert not progress._slice_status()['work']['settlement_transaction_owned']
    progress._slice_status.cache_clear()
