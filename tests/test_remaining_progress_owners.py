"""Current migration owners must pass; severing real delegation must not."""

import pytest

from scripts import check_full_refactor_progress as progress


REMAINING = {
    'activity_reward': (
        'tasks_game_reward_application_owned', 'task_claim_matcher_operation_id_owned',
        'pass_started_operation_recoverable', 'boss_milestone_started_operation_recoverable',
        'boss_rank_started_operation_recoverable', 'boss_rank_legacy_state_projection_retryable',
    ),
    'activity_read_model': ('task_and_pass_matchers_use_feature_application',),
    'activity_config_owner': (
        'activity_overview_reward_gameplay_matchers_use_feature_read_model',
        'config_toggle_matchers_use_separate_config_application',
    ),
    'activity_web_config_owner': ('management_and_config_routes_use_feature_config_application',),
    'activity_boss': ('boss_status_matcher_uses_feature_read_model', 'boss_rank_matcher_uses_feature_read_model'),
    'activity_points_shop': ('default_read_matchers_use_feature_read_model',),
    'dungeon_team': ('team_commands_application_owned', 'team_presentation_feature_owned'),
    'title': (
        'unlock_batch_application_owned', 'title_condition_reads_batch_one_snapshot_per_projection',
        'title_condition_reads_are_read_only_and_legacy_manager_free',
    ),
}


def source(path):
    return (progress.PACKAGE / path).read_text(encoding='utf-8')


def test_all_eighteen_current_owners_pass():
    progress._slice_status.cache_clear()
    report = progress._slice_status()
    assert sum(map(len, REMAINING.values())) == 18
    assert [(group, key) for group, keys in REMAINING.items()
            for key in keys if report[group][key] is not True] == []


@pytest.mark.parametrize(('path', 'old', 'new', 'group', 'key'), [
    ('features/activity/service.py', 'claim_application = _activity_task_claim_application()',
     'claim_application = other_application()', 'activity_reward', 'tasks_game_reward_application_owned'),
    ('features/activity/service.py', 'operation_id or f"activity-task:',
     '"lost-id" or f"activity-task:', 'activity_reward', 'task_claim_matcher_operation_id_owned'),
    ('features/activity/claim_candidates.py', 'application.resume_pending(operation_id, str(user_id))',
     'other.resume_pending(operation_id, str(user_id))', 'activity_reward', 'pass_started_operation_recoverable'),
    ('features/activity/activity_boss.py', 'resume_manual_claim(application, "boss_milestone", operation_id, user_id)',
     'resume_manual_claim(other, "boss_milestone", operation_id, user_id)', 'activity_reward', 'boss_milestone_started_operation_recoverable'),
    ('features/activity/activity_boss.py', 'resume_manual_claim(application, "boss_rank", operation_id, user_id)',
     'resume_manual_claim(other, "boss_rank", operation_id, user_id)', 'activity_reward', 'boss_rank_started_operation_recoverable'),
    ('features/activity_reward/claim_support.py', 'operation_id, "granted", "applied", row["result_status"]',
     'operation_id, "started", "applied", row["result_status"]', 'activity_reward', 'boss_rank_legacy_state_projection_retryable'),
    ('features/activity/query_command_service.py', 'model.pass_text(uid)', 'other.pass_text(uid)',
     'activity_read_model', 'task_and_pass_matchers_use_feature_application'),
    ('features/activity/query_command_service.py', 'model.gameplay_text()', 'other.gameplay_text()',
     'activity_config_owner', 'activity_overview_reward_gameplay_matchers_use_feature_read_model'),
    ('features/activity/mutation_command_service.py', 'self.application.config.set_enabled_result(',
     'other.config.set_enabled_result(', 'activity_config_owner', 'config_toggle_matchers_use_separate_config_application'),
    ('adapters/web/activity.py', 'config_state = _activity_config_application().read()',
     'config_state = other.read()', 'activity_web_config_owner', 'management_and_config_routes_use_feature_config_application'),
    ('features/activity/query_command_service.py', 'model.boss_status_text(uid)', 'other.boss_status_text(uid)',
     'activity_boss', 'boss_status_matcher_uses_feature_read_model'),
    ('features/activity/query_command_service.py', 'model.boss_rank_text("", 15)', 'other.boss_rank_text("", 15)',
     'activity_boss', 'boss_rank_matcher_uses_feature_read_model'),
    ('features/activity/query_command_service.py', 'model.points_text(uid)', 'other.points_text(uid)',
     'activity_points_shop', 'default_read_matchers_use_feature_read_model'),
    ('features/dungeon/team_mutation_command_service.py', 'self.application.transfer(operation_id, user_id, target_id, snapshot)',
     'other.transfer(operation_id, user_id, target_id, snapshot)', 'dungeon_team', 'team_commands_application_owned'),
    ('features/dungeon/query_command_service.py', 'build_team_view_message(view)', 'other_message(view)',
     'dungeon_team', 'team_presentation_feature_owned'),
    ('features/title/auto_unlock.py', 'self.title_application.execute(', 'other.execute(',
     'title', 'unlock_batch_application_owned'),
    ('features/title/title_data.py', 'snapshot = _read_condition_snapshot(str(user_id), all_conditions)',
     'snapshot = _read_condition_snapshot(str(user_id), [])', 'title', 'title_condition_reads_batch_one_snapshot_per_projection'),
    ('features/title/eligibility.py', 'self.player_database, read_only=True,',
     'self.player_database, read_only=False,', 'title', 'title_condition_reads_are_read_only_and_legacy_manager_free'),
])
def test_each_contract_rejects_broken_product_chain(monkeypatch, path, old, new, group, key):
    target = progress.PACKAGE / path
    original_read = type(target).read_text
    original = source(path)
    assert old in original

    def changed_read(self, *args, **kwargs):
        value = original_read(self, *args, **kwargs)
        # Keep an identically spelled decoy outside the actual owner. Token
        # occurrence alone must not repair a severed call chain.
        return value.replace(old, new) + '\n# decoy: ' + old + '\n' if self == target else value

    try:
        monkeypatch.setattr(type(target), 'read_text', changed_read)
        progress._slice_status.cache_clear()
        assert progress._slice_status()[group][key] is False
    finally:
        progress._slice_status.cache_clear()


@pytest.mark.parametrize(('old', 'new'), [
    ('model = self.read_model', 'model = unrelated.read_model'),
    ('model = self.read_model', 'model = self.read_model\n        model = unrelated'),
    ('if action == "center":', 'if action == "center":'),
])
def test_query_model_binding_cannot_be_spoofed(old, new):
    adapter = source('adapters/nonebot/activity_queries.py')
    service = source('features/activity/query_command_service.py')
    routes = {'pass': ('model.pass_text(uid)',)}
    assert progress._activity_query_owned(adapter, service, routes)
    if old == new:
        # A same-named call under the wrong action is not the pass path.
        changed = service.replace('elif action == "pass":', 'elif action == "wrong":')
    else:
        changed = service.replace(old, new)
    assert not progress._activity_query_owned(adapter, changed, routes)


def test_query_adapter_must_await_and_preserve_action():
    adapter = source('adapters/nonebot/activity_queries.py')
    service = source('features/activity/query_command_service.py')
    routes = {'pass': ('model.pass_text(uid)',)}
    assert progress._activity_query_owned(adapter, service, routes)
    for old, new in [
        ('await execute(bot, event, "pass",', 'execute(bot, event, "pass",'),
        ('await execute(bot, event, "pass",', 'await execute(bot, event, "tasks",'),
        ('await send(bot, event, reply, action)', 'send(bot, event, reply, action)'),
        ('legacy.activity_application.read_model', 'legacy.other_application.read_model'),
    ]:
        assert old in adapter
        assert not progress._activity_query_owned(adapter.replace(old, new), service, routes)


def test_query_chain_rejects_nested_decoys_and_rebound_dispatch_state():
    adapter = source('adapters/nonebot/activity_queries.py')
    service = source('features/activity/query_command_service.py')
    routes = {'pass': ('model.pass_text(uid)',)}
    assert progress._activity_query_owned(adapter, service, routes)
    changed = service.replace(
        'content = model.pass_text(uid)',
        'content = other.pass_text(uid)\n'
        '            def unused():\n'
        '                return model.pass_text(uid)',
    )
    assert not progress._activity_query_owned(adapter, changed, routes)
    changed = service.replace(
        'content = model.pass_text(uid)',
        'content = other.pass_text(uid)\n'
        '            if False:\n'
        '                content = model.pass_text(uid)',
    )
    assert not progress._activity_query_owned(adapter, changed, routes)
    changed = service.replace(
        'content = model.pass_text(uid)',
        'content = other.pass_text(uid)\n'
        '            model.pass_text(uid)',
    )
    assert not progress._activity_query_owned(adapter, changed, routes)
    changed = service.replace('model = self.read_model', 'self.read_model = unrelated\n        model = self.read_model')
    assert not progress._activity_query_owned(adapter, changed, routes)
    changed = adapter.replace(
        'reply = query_service().execute(context, action, text)',
        'action = "info"\n    reply = query_service().execute(context, action, text)',
    )
    assert not progress._activity_query_owned(changed, service, routes)
    changed = adapter + '\ndef query_service():\n    return unrelated\n'
    assert not progress._activity_query_owned(changed, service, routes)


def test_resume_granted_state_guard_is_required():
    service = source('features/activity/service.py')
    support = source('features/activity/claim_candidates.py')
    check = lambda value: progress._manual_resume_owned(
        service, 'claim_activity_pass_rewards', 'claim_application', 'pass', value)
    assert check(support)
    assert not check(support.replace('row["status"] == "granted"', 'row["status"] == "started"'))


def test_dungeon_all_eight_actions_require_original_operation_id():
    adapter = source('adapters/nonebot/dungeon_team_mutations.py')
    service = source('features/dungeon/team_mutation_command_service.py')
    assert progress._dungeon_mutations_owned(adapter, service)
    for action in ('create', 'invite', 'join', 'reject', 'leave', 'kick', 'disband', 'transfer'):
        old = 'self.application.' + action + '('
        assert old in service
        assert not progress._dungeon_mutations_owned(adapter, service.replace(old, 'other.' + action + '('))


def test_dungeon_chain_rejects_nested_decoys_and_rebound_receiver():
    adapter = source('adapters/nonebot/dungeon_team_mutations.py')
    service = source('features/dungeon/team_mutation_command_service.py')
    assert progress._dungeon_mutations_owned(adapter, service)
    changed = service.replace(
        'self.application.transfer(operation_id, user_id, target_id, snapshot)',
        'unrelated.transfer(operation_id, user_id, target_id, snapshot)\n'
        '            def unused():\n'
        '                return self.application.transfer(operation_id, user_id, target_id, snapshot)',
    )
    assert not progress._dungeon_mutations_owned(adapter, changed)
    changed = service.replace(
        'self.application.transfer(operation_id, user_id, target_id, snapshot)',
        'unrelated.transfer(operation_id, user_id, target_id, snapshot)\n'
        '            if False:\n'
        '                result = self.application.transfer(operation_id, user_id, target_id, snapshot)',
    )
    assert not progress._dungeon_mutations_owned(adapter, changed)
    changed = service.replace(
        'self.application.transfer(operation_id, user_id, target_id, snapshot)',
        'unrelated.transfer(operation_id, user_id, target_id, snapshot)\n'
        '            self.application.transfer(operation_id, user_id, target_id, snapshot)',
    )
    assert not progress._dungeon_mutations_owned(adapter, changed)
    changed = adapter.replace(
        '    value = mutation_service().execute(',
        '    action = "create"\n    value = mutation_service().execute(',
    )
    assert not progress._dungeon_mutations_owned(changed, service)
    changed = service.replace(
        'user_id = str(context.user_id or "").strip()',
        'self.application = unrelated\n        user_id = str(context.user_id or "").strip()',
    )
    assert not progress._dungeon_mutations_owned(adapter, changed)


def test_manual_claim_rejects_nested_decoy_around_real_dispatch():
    service = source('features/activity/service.py')
    check = lambda value: progress._manual_claim_owned(
        value, 'claim_activity_tasks', '_activity_task_claim_application')
    assert check(service)
    original = '''    result = claim_application.claim(
        operation_id or f"activity-task:{uid}:{runtime_ids.new_id()}", uid, activity_key, tasks, limit
    )'''
    assert original in service
    changed = service.replace(
        original,
        '''    result = other.claim(
        operation_id or f"activity-task:{uid}:{runtime_ids.new_id()}", uid, activity_key, tasks, limit
    )
    def unused_decoy():
        return claim_application.claim(
            operation_id or f"activity-task:{uid}:{runtime_ids.new_id()}", uid, activity_key, tasks, limit
        )''',
        1,
    )
    assert not check(changed)


def test_title_read_owner_and_read_only_flags_are_both_required():
    value = source('features/title/eligibility.py')
    assert progress._title_read_only_owned(value)
    assert not progress._title_read_only_owned(value.replace('read_only=True', 'read_only=False'))
    assert not progress._title_read_only_owned(value.replace('LIVE_PROJECTION_READ_OWNER', 'OTHER_READ_OWNER'))


@pytest.mark.parametrize(('path', 'owner', 'target', 'value'), [
    ('features/activity/query_command_service.py', 'ActivityQueryCommandService', 'self.read_model', 'read_model'),
    ('features/activity/mutation_command_service.py', 'ActivityMutationCommandService', 'self.application', 'application'),
    ('features/dungeon/team_mutation_command_service.py', 'DungeonTeamMutationCommandService', 'self.application', 'application'),
])
def test_constructor_receiver_binding_is_not_a_same_named_decoy(path, owner, target, value):
    original = source(path)
    assert progress._owner_assignment_owned(original, '__init__', target, value, owner=owner)
    old = target + ' = ' + value
    assert old in original
    changed = original.replace(old, target + ' = unrelated\n        decoy = ' + value)
    assert not progress._owner_assignment_owned(changed, '__init__', target, value, owner=owner)
