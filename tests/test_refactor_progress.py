from __future__ import annotations

from pathlib import Path
import unittest
from unittest.mock import patch

from scripts.check_full_refactor_progress import _parse_source, _retry_actions_include, _slice_status, _walk


class RefactorProgressTests(unittest.TestCase):
    def test_retry_action_check_requires_members_and_allows_additional_actions(self):
        source = 'self.retry_started_actions = frozenset({"new", "claim_sign", "claim_collect_phrase"})'
        self.assertTrue(_retry_actions_include(source, "claim_collect_phrase", "claim_sign"))
        self.assertFalse(_retry_actions_include(source, "claim_collect_phrase", "claim_point_shop_item"))
        self.assertFalse(_retry_actions_include('note = "claim_sign"', "claim_sign"))

    def test_progress_ast_cache_reuses_immutable_source_traversals(self) -> None:
        _parse_source.cache_clear()
        _walk.cache_clear()

        source = "value = 1\n"
        tree = _parse_source(source)
        self.assertIs(tree, _parse_source(source))
        self.assertIs(_walk(tree), _walk(tree))
        self.assertEqual(1, _parse_source.cache_info().misses)
        self.assertEqual(1, _parse_source.cache_info().hits)
        self.assertEqual(1, _walk.cache_info().misses)
        self.assertEqual(1, _walk.cache_info().hits)

    def test_progress_report_tracks_interactive_command_ownership(self) -> None:
        interactive = _slice_status()["interactive"]
        self.assertTrue(interactive["static_commands_remain_message_only"])
        self.assertTrue(interactive["effectful_commands_use_interactive_application"])
        self.assertTrue(interactive["application_and_repository_own_reward_effects"])
        self.assertTrue(interactive["startup_migration_manifest_and_service_registered"])
        self.assertTrue(interactive["exp_application_replay_and_asset_effect_tested"])
        self.assertTrue(interactive["legacy_fortune_suppression_has_migrated_matcher"])

    def test_progress_report_tracks_bounded_unique_nearby_display(self) -> None:
        mapping = _slice_status()["map"]
        self.assertTrue(mapping["nearby_display_feature_owned"])
        self.assertTrue(mapping["nearby_display_unique_uid_seek_and_first_pair"])
        self.assertTrue(mapping["nearby_display_bounded_short_read_only"])
        self.assertTrue(mapping["nearby_display_fair_sample_and_legacy_small_order"])
        self.assertTrue(mapping["nearby_display_full_list_and_unbounded_seen_disabled"])

    def test_progress_report_tracks_bounded_fair_random_map_target(self) -> None:
        mapping = _slice_status()["map"]
        self.assertTrue(mapping["random_nearby_target_feature_owned"])
        self.assertTrue(mapping["random_nearby_target_bounded_short_read_only"])
        self.assertTrue(mapping["random_nearby_target_pair_weight_and_boundaries_preserved"])
        self.assertTrue(mapping["random_nearby_target_fair_cooperative_fail_closed"])
        self.assertTrue(mapping["random_nearby_target_full_list_disabled"])

    def test_progress_report_tracks_tianti_frozen_display_owners(self) -> None:
        tianti = _slice_status()["tianti"]
        self.assertTrue(tianti["frozen_display_commands_registered"])
        self.assertTrue(tianti["frozen_dynamic_profile_commands_use_feature_reader"])
        self.assertTrue(tianti["my_tianti_display_uses_feature_presentation"])
        self.assertTrue(tianti["my_qiaoxue_display_uses_feature_reader_and_static_catalog"])
        self.assertTrue(tianti["my_qiaoxue_display_uses_feature_presentation"])
        self.assertTrue(tianti["frozen_static_commands_remain_message_only"])

    def test_progress_report_tracks_single_named_map_target(self) -> None:
        mapping = _slice_status()["map"]
        self.assertTrue(mapping["named_nearby_target_feature_owned"])
        self.assertTrue(mapping["named_nearby_target_single_row_read_only"])
        self.assertTrue(mapping["named_nearby_self_and_empty_semantics_preserved"])
        self.assertTrue(mapping["named_nearby_full_list_disabled"])

    def test_progress_report_tracks_bounded_random_dongfu_selection(self) -> None:
        dongfu = _slice_status()["dongfu"]
        self.assertTrue(dongfu["random_target_feature_owned"])
        self.assertTrue(dongfu["random_target_bounded_short_read_only"])
        self.assertTrue(dongfu["random_target_fair_cooperative_fail_closed"])
        self.assertTrue(dongfu["legacy_random_target_full_list_disabled"])

    def test_progress_report_tracks_single_named_dongfu_target(self) -> None:
        dongfu = _slice_status()["dongfu"]
        self.assertTrue(dongfu["named_target_feature_owned"])
        self.assertTrue(dongfu["named_target_single_row_read_only"])
        self.assertTrue(dongfu["legacy_named_target_list_disabled"])

    def test_progress_report_separates_retained_cache_from_query_peak(self) -> None:
        cache = _slice_status()["field_list_cache"]
        self.assertTrue(cache["shared_entry_and_byte_budget"])
        self.assertTrue(cache["bounded_charge_before_and_after_copy"])
        self.assertTrue(cache["expiry_invalidation_and_lifecycle_release"])
        self.assertEqual(cache["status"], "retained_cache_bounded_query_materialization_open")

    def test_progress_report_tracks_daily_beg_reset_ownership(self) -> None:
        beg = _slice_status()["beg"]
        self.assertTrue(beg["daily_reset_application_owned"])
        self.assertTrue(beg["daily_reset_atomic_no_request_ddl"])
        self.assertTrue(beg["daily_reset_replay_rollback_and_missing_schema_covered"])

    def test_progress_report_tracks_work_offer_projection_owners(self) -> None:
        work = _slice_status()["work"]
        self.assertTrue(work["offer_projection_adapter_wired_to_each_application"])
        self.assertTrue(work["status_application_owns_offer_projection"])
        self.assertTrue(work["refresh_application_owns_offer_projection"])
        self.assertTrue(work["claim_application_owns_offer_projection"])
        self.assertTrue(work["capture_json_projection_application_owned"])
        self.assertTrue(work["offer_projection_applications_own_legacy_json"])

    def test_progress_report_tracks_replay_safe_map_and_pet_claim_effects(self) -> None:
        claims = _slice_status()["game_event_claims"]
        self.assertTrue(claims["pet_travel_claim_effects_outbox_owned"])
        self.assertTrue(claims["pet_travel_claim_effects_dispatched_on_replay"])
        self.assertTrue(claims["claim_projection_receipts_and_migrations_owned"])
        self.assertTrue(claims["claim_projection_runtime_and_cli_reconcile_owned"])
        self.assertTrue(claims["claim_operation_recovery_runtime_and_cli_owned"])
        self.assertTrue(claims["claim_projection_migrations_routed"])
        map_status = _slice_status()["map"]
        self.assertTrue(map_status["mission_claim_effects_outbox_owned"])
        self.assertTrue(map_status["mission_claim_effects_dispatched_on_replay"])

    def test_progress_report_separates_direct_breakthrough_core_from_effect_recovery(self) -> None:
        base = _slice_status()["base"]
        self.assertTrue(base["direct_breakthrough_handler_feature_owned"])
        self.assertTrue(base["direct_breakthrough_startup_migration_registered"])
        self.assertTrue(base["direct_breakthrough_request_path_has_no_ddl"])
        self.assertTrue(base["direct_breakthrough_effects_replay_owned"])
        self.assertTrue(base["direct_breakthrough_effects_runtime_and_cli_owned"])
        self.assertTrue(base["direct_breakthrough_effects_migrations_routed"])

    def test_progress_report_tracks_recoverable_closing_effects(self) -> None:
        buff = _slice_status()["buff"]
        self.assertTrue(buff["closing_settlement_replay_application_owned"])
        self.assertTrue(buff["closing_settlement_request_path_has_no_ddl"])
        self.assertTrue(buff["closing_effects_runtime_and_cli_reconcile_owned"])
        self.assertTrue(buff["closing_effect_projections_have_stable_receipts"])
        self.assertTrue(buff["closing_effects_migrations_routed"])

    def test_progress_report_tracks_normal_closing_effects_scope_v3(self) -> None:
        buff = _slice_status()["buff"]
        self.assertTrue(buff["closing_effects_application_feature_owned"])
        self.assertTrue(buff["closing_effects_default_runtime_feature_owned"])
        self.assertTrue(buff["closing_effects_legacy_receipts_remain_explicit"])

    def test_progress_report_tracks_normal_closing_enter_scope(self) -> None:
        buff = _slice_status()["buff"]
        self.assertTrue(buff["closing_enter_handler_application_owned"])
        self.assertTrue(buff["closing_enter_operation_identity_event_stable"])
        self.assertTrue(buff["closing_enter_application_owns_attached_uow_and_ledger"])
        self.assertTrue(buff["closing_enter_repository_cas_and_statistics_owned"])
        self.assertTrue(buff["closing_enter_rejection_and_replay_statuses_explicit"])
        self.assertTrue(buff["closing_enter_request_path_has_no_ddl"])
        self.assertTrue(buff["closing_enter_migrations_registered_and_routed"])

    def test_progress_report_tracks_normal_closing_reward_scope_v2(self) -> None:
        buff = _slice_status()["buff"]
        self.assertTrue(buff["closing_reward_handler_application_owned"])
        self.assertTrue(buff["closing_reward_snapshot_calculation_owned"])
        self.assertTrue(buff["closing_reward_replay_before_snapshot_reads"])
        self.assertTrue(buff["closing_reward_operation_identity_event_stable"])
        self.assertTrue(buff["closing_reward_stone_alias_uses_same_application_path"])

    def test_closing_replay_gate_rejects_missing_or_early_stage_without_breaking_report(self) -> None:
        facade = (Path(__file__).resolve().parents[1]) / 'nonebot_plugin_xiuxian_2/features/buff/presentation/buff_commands.py'
        read_text = Path.read_text
        source = read_text(facade, encoding="utf-8")
        start = source.index("async def out_closing_")
        end = source.index("@mind_state.handle", start)
        handler = source[start:end]
        stage = "    user_mes = dict(user_info)\n"
        without_stage = handler.replace(stage, "", 1)
        early_stage = without_stage.replace("    closing_operation_id =", stage + "    closing_operation_id =", 1)
        for name, candidate in (("missing", without_stage), ("before_replay", early_stage)):
            with self.subTest(stage=name):
                replacement = source[:start] + candidate + source[end:]

                def read_candidate(path, *args, **kwargs):
                    return replacement if path == facade else read_text(path, *args, **kwargs)

                _slice_status.cache_clear()
                try:
                    with patch.object(Path, "read_text", read_candidate):
                        report = _slice_status()
                    self.assertFalse(report["buff"]["closing_reward_replay_before_snapshot_reads"])
                    self.assertTrue(report["sect"]["name_refresh_application_owned"])
                finally:
                    _slice_status.cache_clear()

    def test_progress_report_tracks_avatar_identity_cutover(self) -> None:
        avatar = _slice_status()["avatar_identity"]
        self.assertTrue(avatar["migration_is_player_db_only"])
        self.assertTrue(avatar["initialization_migration_is_player_db_only"])
        self.assertTrue(avatar["legacy_avatar_rows_preserved_and_prebuilt"])
        self.assertTrue(avatar["active_id_writes_are_player_owned_and_atomic"])
        self.assertTrue(avatar["active_id_reads_use_application_and_preserve_priority"])
        self.assertTrue(avatar["initialization_is_player_application_owned_and_recoverable"])
        self.assertTrue(avatar["request_path_has_no_ddl"])

    def test_progress_report_tracks_dufang_share_repository_cutover(self) -> None:
        dufang = _slice_status()["dufang"]
        self.assertTrue(dufang["share_application_owned"])
        self.assertTrue(dufang["share_resume_reachable"])
        self.assertTrue(dufang["share_repository_owned"])
        self.assertTrue(dufang["share_legacy_settlement_disabled"])
        self.assertTrue(dufang["share_request_path_has_no_ddl"])
        self.assertTrue(dufang["share_ledger_identity_stable"])
        self.assertTrue(dufang["share_player_receipt_recovery_owned"])
        self.assertTrue(dufang["share_migrations_registered_and_routed"])
        self.assertTrue(dufang["bet_payout_request_path_has_no_ddl"])
        self.assertTrue(dufang["bet_payout_missing_schema_fails_closed"])
        self.assertTrue(dufang["bet_payout_migration_registered"])
        self.assertTrue(dufang["bet_resolution_migrations_registered"])
        self.assertTrue(dufang["bet_resolution_replay_uses_frozen_plan"])
        self.assertTrue(dufang["bet_payout_player_stats_use_outbox_receipts"])
        self.assertTrue(dufang["bet_payout_started_ledger_recovers"])
        self.assertTrue(dufang["bet_payout_pending_reconciliation_is_bounded"])
        self.assertTrue(dufang["storage_audit_is_read_only_and_bounded"])
        self.assertTrue(dufang["backup_capacity_preflight_is_shared_and_fail_closed"])
        self.assertTrue(dufang["payout_result_is_read_only"])
        self.assertTrue(dufang["sharing_preference_commands_use_application"])
        self.assertTrue(dufang["sharing_preferences_repository_is_schema_owned"])
        self.assertTrue(dufang["sharing_preferences_migration_registered_and_player_db_only"])
        self.assertTrue(dufang["legacy_stats_import_application_owned_and_idempotent"])

    def test_progress_report_tracks_compensation_claim_cleanup_boundary(self) -> None:
        compensation = _slice_status()["compensation"]
        self.assertTrue(compensation["claim_delete_application_owned"])
        self.assertTrue(compensation["claim_delete_request_path_has_no_ddl"])
        self.assertTrue(compensation["claim_delete_is_atomic_with_definition"])
        self.assertTrue(compensation["claim_delete_admin_handlers_handle_failure"])

    def test_progress_report_tracks_boss_weekly_purchase_read_ownership(self) -> None:
        boss = _slice_status()["boss"]
        self.assertTrue(boss["weekly_purchase_snapshot_application_owned"])
        self.assertTrue(boss["weekly_purchase_snapshot_read_only_and_no_ddl"])
        self.assertTrue(boss["weekly_purchase_handlers_use_feature_snapshot"])
        self.assertTrue(boss["weekly_purchase_snapshot_and_write_share_schema_selection"])
        self.assertTrue(boss["weekly_purchase_legacy_row_initialized_only_on_success"])

    def test_progress_report_tracks_arena_cutovers_and_active_blockers(self) -> None:
        slices = _slice_status()
        # Static required keys preserve migration contracts independently.
        # Repeated identical keys are checked once; no failed gate is skipped.
        required = {
            'arena': """
                state_application_owned legacy_state_owner_disabled legacy_transaction_service_isolated
                legacy_transaction_imports_explicit weekly_rank_application_owned legacy_scheduler_disabled
                daily_reward_application_owned legacy_daily_reward_disabled
            """.split(),
            'sign_in': """
                legacy_fallback_explicit_only task_application_owned lottery_application_owned
                effects_outbox_reconcile_owned
            """.split(),
            'tasks': """
                progress_application_owned progress_repository_owned progress_request_path_has_no_ddl
                status_read_application_owned status_commands_use_non_mutating_read status_read_uses_read_only_uow
                status_read_missing_schema_fails_closed progress_migration_registered claim_schema_migration_registered
                claim_recovery_migrations_registered claim_application_owned claim_default_entry_owned
                claim_task_definition_compatibility claim_started_operation_recoverable claim_request_path_has_no_ddl
                claim_request_path_avoids_attached_transaction claim_schema_migrations_owned reward_claim_legacy_boundary
                legacy_progress_implementation_retained legacy_transaction_reexports_explicit
            """.split(),
            'tower': """
                state_application_owned legacy_state_owner_disabled global_reset_application_owned
                global_reset_repository_atomic global_reset_request_path_has_no_ddl global_reset_replay_protected
                global_reset_schema_migration_owned global_reset_scheduler_uses_stable_week_id global_reset_admin_uses_event_id
                ranking_application_owned ranking_query_bounded_and_stable ranking_legacy_full_scan_removed
                stamina_refund_application_owned
            """.split(),
            'training': """
                state_application_owned legacy_state_owner_disabled event_application_owned
                event_default_entry_owned event_repository_atomic event_request_path_has_no_ddl
                event_migrations_registered purchase_application_owned purchase_default_entry_owned
                purchase_repository_atomic purchase_request_path_has_no_ddl purchase_migrations_registered
                reset_application_owned reset_default_entry_owned reset_repository_atomic
                reset_request_path_has_no_ddl reset_clock_injected reset_migrations_registered
                item_catalog_is_lazy_and_shared purchase_reset_compatibility_retained
            """.split(),
            'work': """
                daily_refresh_application_owned legacy_daily_refresh_disabled admin_global_reset_application_owned
                admin_global_reset_reuses_platform_ledger admin_global_reset_atomic_without_ddl_or_user_cache admin_global_reset_replay_conflict_and_rollback_covered
                item_accelerate_application_owned legacy_item_accelerate_disabled capture_application_owned
                legacy_item_capture_disabled capture_json_projection_application_owned offer_generation_reuses_profile_snapshot
                offer_generation_has_no_legacy_handle_import unused_item_cache_not_constructed refresh_application_owned
                legacy_refresh_default_path_disabled refresh_repository_has_no_request_ddl offer_projection_has_no_request_ddl
                refresh_migration_registered legacy_refresh_isolated_with_compatibility_export abort_cleanup_application_owned
                legacy_abort_cleanup_default_path_disabled abort_cleanup_repository_has_no_request_ddl abort_cleanup_migration_registered
                legacy_abort_cleanup_isolated_with_compatibility_export claim_default_entry_owned claim_runtime_default_has_no_legacy_repository
                claim_repository_has_no_request_ddl claim_migration_registered settlement_repository_has_no_request_ddl
                settlement_migration_registered settlement_application_owned settlement_transaction_owned
                legacy_settlement_isolated_with_compatibility_export legacy_item_use_isolated_with_compatibility_export legacy_daily_refresh_isolated_with_compatibility_export
                item_use_migrations_registered
            """.split(),
            'activity_reward': """
                claim_all_application_owned legacy_claim_all_disabled claim_all_startup_schema_owned
                claim_all_legacy_receipts_imported claim_all_game_db_default claim_all_web_default_owned
                claim_all_command_default_owned tasks_game_reward_application_owned tasks_started_operation_recoverable
                tasks_startup_schema_and_receipt_backfill tasks_legacy_state_projection_retryable task_claim_matcher_operation_id_owned
                pass_game_reward_application_owned pass_started_operation_recoverable pass_startup_schema_and_receipt_backfill
                pass_legacy_state_projection_retryable pass_claim_matcher_operation_id_owned pass_compatibility_facade_isolated
                pass_claim_all_child_operation_id_stable boss_milestone_game_reward_application_owned boss_milestone_started_operation_recoverable
                boss_milestone_startup_schema_and_receipt_backfill boss_milestone_legacy_state_projection_retryable boss_milestone_compatibility_facade_isolated
                boss_milestone_claim_all_child_operation_id_stable boss_claim_matcher_operation_id_owned boss_rank_game_reward_application_owned
                boss_rank_started_operation_recoverable boss_rank_startup_schema_and_receipt_backfill boss_rank_legacy_state_projection_retryable
                boss_rank_compatibility_facade_isolated boss_rank_claim_all_child_operation_id_stable state_migrations_registered_game_only
                state_legacy_backfill_read_only_bounded_conflict_checked state_migration_disk_preflight state_default_storage_is_game_db
                state_transaction_services_use_migrated_schema state_default_reward_and_boss_paths_use_game_db state_web_management_targets_game_db_and_keeps_config_separate
                state_legacy_projection_cutover_complete_but_source_retained
            """.split(),
            'activity_read_model': """
                task_and_pass_matchers_use_feature_application activity_application_composes_read_model read_model_repository_is_read_only_and_has_no_ddl
                read_model_rendering_matches_legacy_contract
            """.split(),
            'activity_config_owner': """
                activity_overview_reward_gameplay_matchers_use_feature_read_model activity_overview_uses_one_read_only_game_snapshot config_toggle_matchers_use_separate_config_application
                config_owner_uses_activity_event_store_and_repairs_projection_replay config_owner_target_replay_conflict_and_revision_contracts_tested
            """.split(),
            'activity_web_config_owner': """
                management_and_config_routes_use_feature_config_application configuration_http_contracts_are_exercised_through_flask_client static_template_routes_are_explicit_read_only_compatibility
            """.split(),
            'activity_web_admin_data_owner': """
                data_routes_use_feature_owned_admin_data_application admin_data_uses_read_only_snapshot_and_atomic_existing_schema_writes admin_data_http_and_legacy_response_contracts_are_tested
            """.split(),
            'web_pages_presentation_owner': """
                page_handlers_remain_session_template_or_static_adapters page_permissions_and_global_csrf_remain_declared browser_session_and_static_http_contracts_are_tested
            """.split(),
            'updater_owner': """
                status_commands_use_updater_application web_update_routes_use_updater_application application_preflights_asset_and_orders_backups_before_update
                remote_release_metadata_is_rendered_as_text updater_application_manager_and_http_contracts_are_tested
            """.split(),
            'plugin_backup_catalog_owner': """
                legacy_route_uses_catalog_application catalog_preserves_list_contract_without_path_disclosure catalog_is_read_only_and_handles_missing_entries
                catalog_application_and_http_contracts_are_tested
            """.split(),
            'plugin_backup_local_file_owner': """
                legacy_file_routes_use_feature_application file_operations_share_catalog_filename_policy_and_reject_symlinks batch_delete_preserves_partial_result_contract
                file_repository_and_http_contracts_are_tested
            """.split(),
            'plugin_backup_restore_owner': """
                both_legacy_restore_routes_share_feature_application application_owns_restore_order_and_runtime_boundary repository_bounds_and_validates_zip_before_overlay
                restore_behavior_and_failure_boundaries_are_tested
            """.split(),
            'plugin_backup_cloud_owner': """
                legacy_cloud_routes_use_feature_application cloud_restore_fetch_and_restore_share_feature_owners application_bounds_batches_and_preserves_partial_results
                repository_bounds_webdav_and_atomically_installs_archives manager_compatibility_methods_and_cloud_contracts_are_tested
            """.split(),
            'database_backup_owner': """
                database_routes_use_feature_application manager_methods_are_compatibility_forwarders repository_bounds_zip_restore_and_cloud_io
                restore_cloud_fallback_batch_bounds_and_behavior_tested database_routes_keep_admin_csrf_and_legacy_contracts_tested
            """.split(),
            'config_backup_owner': """
                config_routes_use_feature_application manager_methods_are_compatibility_forwarders repository_bounds_json_and_cloud_io
                import_restore_and_manual_cloud_behavior_are_tested routes_keep_admin_csrf_and_legacy_contracts_tested
            """.split(),
            'plugin_backup_creation_owner': """
                manager_compatibility_entrypoint_delegates_to_feature_owner archive_creation_preserves_exclusions_and_installs_atomically cloud_and_local_retention_failures_do_not_invalidate_local_archive
            """.split(),
            'manual_backup_owner': """
                legacy_route_uses_cross_type_application application_runs_both_types_and_cleans_shared_cloud_once legacy_page_is_preserved_as_a_login_gated_template_compatibility_route
                manual_route_auth_csrf_and_partial_result_contracts_are_tested
            """.split(),
            'activity_static_help': """
                help_and_manage_remain_static_compatibility_handlers
            """.split(),
            'activity_boss': """
                boss_status_matcher_uses_feature_read_model boss_rank_matcher_uses_feature_read_model boss_read_repository_is_read_only_bounded_no_hp_init
                boss_attack_application_owned boss_settlement_atomic_replay_conflict_cas_and_rollback boss_settlement_uses_existing_state_schema
                boss_operation_id_and_item_damage_stable boss_legacy_settlement_default_path_isolated
            """.split(),
            'activity_points_shop': """
                default_read_matchers_use_feature_read_model default_purchase_uses_feature_owned_repository purchase_assets_and_receipt_share_atomic_startup_schema
                historical_receipts_and_interrupted_requests_replay_safely
            """.split(),
            'dungeon_team': """
                team_commands_application_owned legacy_team_service_factories_removed team_reads_application_owned
                legacy_team_read_helpers_disabled invite_expiry_application_owned invite_mapping_isolated
                legacy_team_transaction_service_isolated legacy_team_transaction_imports_explicit team_presentation_feature_owned
                team_presentation_legacy_identity_preserved team_schema_startup_migrated team_members_projection_migrated
                team_member_lookup_bounded explore_team_lookup_bounded team_user_lookup_game_owner
                team_membership_projection_sync team_reads_use_read_only_uow team_request_path_has_no_ddl
                team_schema_missing_fails_closed session_schema_missing_fails_closed session_aba_schema_required
                explore_settlement_schema_startup_migrated explore_settlement_request_path_has_no_ddl explore_settlement_missing_schema_retryable
                dungeon_reset_request_path_has_no_ddl dungeon_global_state_read_feature_owned reset_clock_injected
                reset_business_date_uses_scheduler_timezone reset_crossday_business_date_frozen reset_progress_uses_published_snapshot
                reset_manual_crossday_replay_covered explore_random_sources_operation_scoped explore_resolution_intent_frozen_inputs
            """.split(),
            'bank': """
                deposit_application_owned v1_web_game_db_owned v1_web_started_operation_recoverable
                v1_web_snapshots_checked request_time_legacy_bootstrap_removed withdrawal_application_owned
                upgrade_application_owned interest_application_owned legacy_deposit_disabled
                legacy_withdrawal_disabled legacy_upgrade_disabled legacy_interest_disabled
                legacy_operation_receipts_read_only legacy_account_reads_removed_from_matcher legacy_account_reader_is_explicit_read_only_compatibility
                legacy_account_write_compatibility_isolated legacy_account_writer_has_no_production_callers legacy_account_reader_has_no_production_callers
                bank_interest_scheduler_absent legacy_bank_rollback_not_default_composed account_schema_migration_required
                account_writes_require_startup_schema legacy_account_request_fallbacks_removed legacy_account_backfill_is_bounded_conflict_checked_and_space_preflighted
                first_upgrade_and_interest_bootstrap_owned upgrade_preserves_interest_clock
            """.split(),
            'map': """
                interactive_application_owned resource_application_owned combat_engine_injected
                reward_resolver_feature_owned map_item_catalog_lazy static_json_provider_owned
                legacy_interactive_disabled legacy_resource_disabled legacy_transactions_isolated
                legacy_transaction_compatibility_explicit map_dtos_feature_owned
            """.split(),
            'sect': """
                membership_application_owned membership_service_isolated membership_compatibility_import_isolated
                economy_application_owned daily_maintenance_application_owned daily_maintenance_service_isolated
                daily_maintenance_rollback_import_isolated legacy_membership_disabled legacy_membership_getter_removed
                legacy_transaction_service_import_removed stale_legacy_service_getters_removed owner_inherit_application_owned
                owner_inherit_service_isolated close_mountain_application_owned close_mountain_service_isolated
                join_state_application_owned join_state_services_isolated disband_application_owned
                disband_services_isolated disband_rollback_import_isolated weekly_claim_application_owned
                weekly_claim_legacy_service_isolated weekly_claim_rollback_import_isolated weekly_status_sect_info_application_owned
                weekly_claim_repository_owned weekly_claim_request_path_has_no_ddl weekly_claim_migrations_registered
                weekly_claim_player_migration_routed weekly_claim_default_has_no_legacy_service scheduled_grant_application_owned
                scheduled_grant_target_query_application_owned scheduled_grant_repository_owned scheduled_grant_request_path_has_no_ddl
                scheduled_grant_success_result_owned scheduled_grant_migration_registered scheduled_grant_migration_game_only
                fairyland_claim_status_application_owned fairyland_claim_status_repository_owned fairyland_claim_status_read_only
                fairyland_claim_status_no_player_manager fairyland_claim_service_isolated fairyland_claim_rollback_import_isolated
                elixir_claim_application_owned elixir_claim_service_isolated elixir_claim_rollback_import_isolated
                member_join_service_isolated member_join_rollback_import_isolated shop_purchase_application_owned
                shop_purchase_service_isolated shop_purchase_rollback_import_isolated main_buff_learn_application_owned
                main_buff_learn_service_isolated main_buff_learn_rollback_import_isolated secondary_buff_learn_application_owned
                secondary_buff_learn_service_isolated secondary_buff_learn_rollback_import_isolated sect_default_repository_has_no_legacy_fallback
                sect_task_claim_application_owned sect_task_claim_repository_owned sect_task_claim_request_path_has_no_ddl
                sect_task_claim_migration_registered sect_task_claim_migration_game_only task_settlement_repository_owned
                task_settlement_request_path_has_no_ddl task_settlement_clock_injected task_settlement_migration_registered
                task_settlement_migration_game_only sect_directory_application_owned sect_directory_repository_owned
                sect_directory_query_read_only sect_active_names_repository_owned sect_active_names_application_owned
                sect_info_application_owned sect_info_repository_owned sect_info_repository_read_only
                sect_id_by_name_repository_owned sect_id_by_name_application_owned inactive_owner_sect_state_application_owned
                inactive_owner_sect_state_repository_owned inactive_owner_sect_state_read_only inactive_owner_profile_application_owned
                inactive_owner_profile_repository_owned inactive_owner_reads_fully_feature_owned sect_member_list_application_owned
                sect_member_list_repository_owned sect_member_list_read_only sect_member_utils_application_injected
                sect_member_utils_no_legacy_manager sect_member_utils_info_reads_feature_owned sect_member_utils_join_count_feature_owned
                sect_user_profile_repository_owned sect_user_profile_facade_owned sect_user_profile_helper_default_owned
                sect_user_name_profile_repository_owned sect_user_name_profile_facade_owned sect_weekly_progress_profile_application_owned
                sect_weekly_progress_manager_no_legacy_manager activity_timestamp_application_owned activity_timestamp_repository_owned
                activity_timestamp_clock_injected activity_timestamp_legacy_format_preserved activity_timestamp_order_preserved
                activity_timestamp_read_application_owned activity_timestamp_read_repository_owned activity_timestamp_legacy_timezone_safe
            """.split(),
            'natal_treasure': """
                awaken_application_owned legacy_awaken_disabled effect_upgrade_application_owned
            """.split(),
            'world_events': """
                claim_application_owned attack_application_owned attack_legacy_settlement_disconnected
                legacy_attack_settlement_isolated attack_request_path_has_no_ddl attack_player_migration_registered
                attack_player_migration_routed lifecycle_application_owned lifecycle_default_has_no_legacy_service
                legacy_lifecycle_service_isolated lifecycle_request_path_has_no_ddl lifecycle_player_migration_registered
                lifecycle_player_migration_routed wave_refresh_application_owned wave_refresh_default_has_no_legacy_service
                legacy_wave_refresh_service_isolated wave_refresh_request_path_has_no_ddl wave_refresh_player_migration_registered
                wave_refresh_player_migration_routed spirit_vein_application_owned spirit_vein_default_has_no_legacy_service
                legacy_spirit_vein_service_isolated spirit_vein_request_path_has_no_ddl spirit_vein_player_migration_registered
                spirit_vein_player_migration_routed claim_repository_owned claim_request_path_has_no_ddl
                claim_game_migration_registered claim_game_migration_routed legacy_claim_service_isolated
                legacy_claim_disabled
            """.split(),
            'rift': """
                entry_application_owned legacy_entry_disabled demon_token_application_owned
                legacy_demon_token_disabled demon_token_migrations_registered speedup_default_repository_owned
                speedup_migrations_registered speedup_request_path_has_no_ddl legacy_speedup_getter_disabled
                generation_application_owned legacy_generation_disabled generation_migrations_registered
                generation_request_path_has_no_ddl termination_application_owned legacy_termination_disabled
                termination_migrations_registered termination_request_path_has_no_ddl key_event_default_repository_owned
                legacy_key_event_disabled key_event_migrations_registered key_event_request_path_has_no_ddl
                settlement_default_repository_owned legacy_settlement_disabled settlement_migrations_registered
                settlement_request_path_has_no_ddl entry_default_repository_owned entry_migrations_registered
                entry_request_path_has_no_ddl entry_read_projection_repository_owned entry_read_projection_has_no_ddl
                legacy_entry_read_disabled cooldown_read_projection_repository_owned cooldown_read_request_path_has_no_ddl
                legacy_cooldown_read_disabled boss_battle_engine_provider_wired boss_battle_buff_random_source_wired
                boss_battle_status_writeback_isolated boss_battle_skill_provider_read_only boss_battle_item_provider_read_only
                boss_battle_items_lazy speedup_application_owned settlement_application_owned
                key_event_application_owned
            """.split(),
            'back': """
                daily_pill_usage_reset_application_owned daily_pill_usage_reset_atomic_no_request_ddl cultivation_item_application_owned
                legacy_cultivation_item_disabled skill_learning_application_owned legacy_skill_learning_disabled
                lottery_talisman_application_owned legacy_lottery_talisman_disabled stone_reward_application_owned
                legacy_stone_reward_disabled three_cultivation_pill_application_owned legacy_three_cultivation_pill_disabled
                breakthrough_rate_item_application_owned legacy_breakthrough_rate_item_disabled recovery_item_application_owned
                legacy_recovery_item_disabled permanent_atk_item_application_owned legacy_permanent_atk_item_disabled
                alchemy_application_owned legacy_alchemy_disabled unbind_application_owned
                legacy_unbind_disabled repair_application_owned legacy_repair_disabled
                equipment_unequip_application_owned equipment_equip_application_owned pet_egg_application_owned
                package_application_owned accessory_package_application_owned
            """.split(),
            'partner_cultivation': """
                application_owned repository_owned legacy_default_disabled
                usage_settled_atomically migration_owned request_path_has_no_ddl
            """.split(),
            'past_life': """
                item_catalog_lazy reset_one_application_owned legacy_reset_one_disabled
                reset_all_application_owned legacy_reset_all_disabled
            """.split(),
            'dufang': """
                share_application_owned legacy_share_disabled
            """.split(),
            'fusion': """
                single_application_owned legacy_single_disabled batch_application_owned
                legacy_batch_disabled item_catalog_lazy legacy_service_factory_removed
                repository_transaction_owned request_path_has_no_ddl operation_schema_migration_owned
                legacy_import_identity_preserved
            """.split(),
            'title': """
                equip_replay_application_owned legacy_equip_replay_disabled legacy_unequip_replay_disabled
                unlock_batch_application_owned legacy_unlock_batch_disabled title_state_read_application_owned
                title_state_read_legacy_disabled title_state_read_has_no_ddl title_state_and_replay_reads_use_read_only_uow
                title_condition_read_application_owned title_condition_reads_batch_one_snapshot_per_projection title_condition_reads_are_read_only_and_legacy_manager_free
                title_check_commands_reuse_condition_snapshot mentor_title_grant_application_owned mentor_title_state_read_application_owned
                legacy_mentor_title_writer_disabled
            """.split(),
            'boss': """
                reward_integral_application_owned reward_integral_legacy_writer_disabled manual_spawn_application_owned
                legacy_manual_spawn_disabled manual_spawn_repository_owned daily_limit_repository_owned
                world_boss_request_path_has_no_ddl world_boss_player_migration_registered full_refresh_application_owned
                full_refresh_repository_owned full_refresh_migration_registered full_refresh_request_path_has_no_ddl
                full_refresh_replay_cas_and_rollback full_refresh_legacy_service_not_default battle_application_owned
                legacy_battle_settlement_disabled player_state_composition_owner player_state_default_fails_closed_without_legacy_fallback
                daily_limit_application_owned punishment_application_owned item_catalog_lazy
            """.split(),
            'base': """
                reward_service_legacy_connection_lazy reward_service_item_catalog_lazy rename_application_owned
                legacy_rename_disabled rename_service_isolated stone_contest_service_isolated
                stone_contest_default_application_owned stone_contest_web_route_application_owned stone_contest_request_path_has_no_ddl
                stone_contest_startup_migration_registered stone_theft_default_application_owned stone_theft_request_path_has_no_ddl
                stone_theft_startup_migration_registered stone_theft_migration_game_only stone_robbery_default_application_owned
                stone_robbery_request_path_has_no_ddl stone_robbery_startup_migrations_registered stone_robbery_migrations_routed_game_and_player
                stone_robbery_service_isolated root_reroll_default_application_owned root_reroll_repository_has_no_request_ddl
                root_reroll_startup_migration_registered root_reroll_migration_game_only xiangyuan_service_isolated
                breakthrough_service_isolated ordinary_tribulation_service_isolated destiny_tribulation_service_isolated
                heart_devil_tribulation_service_isolated pill_fusion_service_isolated tribulation_state_migration_service_isolated
                refund_stamina_application_owned
            """.split(),
            'puppet': """
                purchase_application_owned upgrade_application_owned harvest_application_owned
                legacy_harvest_disabled default_application_has_no_legacy_repository status_application_owned
                legacy_status_io_disabled scheduler_enabled_users_bounded status_schema_startup_migration_registered
                status_repository_has_no_request_ddl_and_uses_ledger status_replay_conflict_and_rollback_covered
            """.split(),
            'pet': """
                active_switch_application_owned skill_replace_application_owned legacy_skill_replace_disabled
                legacy_active_switch_disabled
            """.split(),
            'trade': """
                xianshi_listing_application_owned xianshi_auto_listing_application_owned legacy_xianshi_auto_listing_disabled
                xianshi_fast_listing_application_owned legacy_xianshi_fast_listing_disabled xianshi_system_listing_application_owned
                legacy_xianshi_system_listing_disabled xianshi_name_removal_application_owned legacy_xianshi_name_removal_disabled
                xianshi_admin_removal_application_owned legacy_xianshi_admin_removal_disabled xianshi_clear_application_owned
                legacy_xianshi_clear_disabled purchase_application_owned purchase_compatibility_repository_direct
                legacy_purchase_disabled guishi_compatibility_repository_direct guishi_legacy_service_isolated
                guishi_legacy_getter_removed guishi_deposit_application_owned legacy_guishi_deposit_disabled
                guishi_withdraw_application_owned legacy_guishi_withdraw_disabled guishi_qiugou_application_owned
                legacy_guishi_qiugou_disabled guishi_baitan_application_owned legacy_guishi_baitan_disabled
                guishi_cancel_qiugou_application_owned legacy_guishi_cancel_qiugou_disabled guishi_cancel_baitan_application_owned
                legacy_guishi_cancel_baitan_disabled guishi_matching_application_owned legacy_guishi_matching_disabled
                guishi_expired_cleanup_application_owned legacy_guishi_expired_cleanup_disabled guishi_take_application_owned
                legacy_guishi_take_disabled
            """.split(),
            'auction': """
                bid_application_owned bid_effects_owned bid_outbox_reconcile_owned
                bid_started_operation_recoverable queue_application_owned queue_display_queries_application_owned
                legacy_queue_disabled session_start_application_owned session_start_uses_settlement_application
                settlement_application_owned settlement_effects_owned settlement_outbox_reconcile_owned
                settlement_projection_ids_idempotent settlement_started_operation_recoverable settlement_compat_effects_disabled
                legacy_settlement_disabled trade_web_actions_application_owned trade_web_finish_uses_settlement_ledger_directly
                trade_web_session_routes_admin trade_web_real_route_replay_and_effects_covered legacy_trade_auction_session_isolated
                legacy_trade_auction_session_feature_owned legacy_settlement_adapter_feature_owned display_queries_application_owned
                display_query_repository_does_not_own_ddl scheduler_query_application_owned
            """.split(),
            'buff': """
                blessed_open_application_owned legacy_blessed_open_disabled blessed_rename_application_owned
                legacy_blessed_rename_disabled blessed_upgrade_application_owned legacy_blessed_upgrade_disabled
                stone_training_application_owned player_experience_normalization_owned training_lifecycle_application_owned
                training_lifecycle_request_path_has_no_ddl training_lifecycle_startup_migrations_registered training_lifecycle_stats_and_weekly_task_owned
                closing_settlement_application_owned pvp_application_owned partner_token_application_owned
                legacy_partner_token_disabled
            """.split(),
            'impart': """
                love_sand_application_owned card_compose_application_owned card_disassemble_application_owned
                prayer_stats_transaction_owned prayer_request_path_has_no_ddl prayer_schema_migrations_owned
                prayer_application_owned
            """.split(),
            'mixelixir': """
                harvest_level_application_owned legacy_harvest_level_disabled daily_reset_application_owned
                daily_reset_atomic_and_no_request_ddl runtime_default_has_no_legacy_repository
            """.split(),
            'dongfu': """
                plant_application_owned harvest_application_owned harvest_snapshot_application_owned
                harvest_effects_outbox_atomic visit_reward_payload_is_stable_and_replay_preserves_gain infiltration_plan_freezes_branch_and_operation_id
                legacy_infiltration_receipts_replayed_before_checks static_map_and_visit_profile_reads_are_feature_owned fertilize_application_owned
                accelerate_application_owned patrol_application_owned inventory_facade_has_no_direct_mutator
                infiltrate_success_application_owned legacy_infiltrate_success_disabled infiltrate_failure_application_owned
                legacy_infiltrate_failure_disabled legacy_transactions_isolated legacy_transaction_compatibility_preserved
                operation_request_paths_have_no_ddl operation_schema_startup_migration_owned array_upgrade_application_owned
                expansion_slots_persisted_with_assets expansion_handler_has_no_legacy_writeback harvest_snapshot_handler_has_no_legacy_writeback
                status_read_application_owned status_read_has_no_legacy_writeback infiltration_eligibility_has_no_legacy_writeback
                status_display_has_no_legacy_writeback status_schema_startup_migration_owned
            """.split(),
            'impart_pk': """
                training_replay_application_owned legacy_training_replay_disabled closing_enter_replay_application_owned
                legacy_closing_enter_replay_disabled closing_settlement_replay_application_owned legacy_closing_settlement_replay_disabled
                explore_replay_application_owned legacy_explore_replay_disabled battle_replay_application_owned
                legacy_battle_replay_disabled
            """.split(),
            'admin': """
                item_destroy_application_owned rename_application_owned exp_adjust_application_owned
                level_change_application_owned novice_reset_application_owned novice_reset_repository_uses_existing_ledger
                novice_reset_request_path_has_no_ddl novice_reset_replay_and_rollback_covered root_change_application_owned
                impart_stone_application_owned accessory_application_owned player_status_batch_application_owned
                item_batch_application_owned accessory_batch_application_owned impart_stone_batch_application_owned
                impart_stone_batch_request_path_has_no_ddl impart_stone_batch_disk_preflight_and_bounded_roster impart_stone_batch_startup_migration_registered
                impart_stone_batch_migration_game_only blackhouse_application_owned player_status_application_owned
                stone_default_application_owned stone_legacy_repository_not_default_composed stone_request_path_has_no_ddl
                stone_replay_payload_and_audit_atomic stone_startup_migration_registered stone_started_operation_recoverable
                global_stone_batch_application_owned global_stone_batch_legacy_update_removed global_stone_batch_async_and_resumable
                global_stone_batch_duplicate_request_guarded global_stone_batch_request_path_has_no_ddl global_stone_batch_disk_preflight
                global_stone_batch_startup_migration_registered exp_request_path_has_no_ddl exp_startup_migration_registered
                item_destroy_request_path_has_no_ddl item_destroy_startup_migration_registered item_destroy_missing_schema_reported
                item_destroy_migration_game_only item_grant_request_path_has_no_ddl item_grant_startup_migration_registered
                item_grant_schema_missing_reported item_grant_migration_game_only
            """.split(),
            'player_state': """
                battle_vital_write_application_owned battle_vital_legacy_writer_disabled battle_vital_repository_is_bounded_and_no_ddl
                battle_vital_schema_failure_is_observable
            """.split(),
        }
        for feature, keys in required.items():
            for key in keys:
                with self.subTest(feature=feature, key=key):
                    self.assertTrue(slices[feature][key])

    def test_progress_report_tracks_daily_sign_reset_ownership(self) -> None:
        sign_in = _slice_status()["sign_in"]
        self.assertTrue(sign_in["daily_reset_application_owned"])
        self.assertTrue(sign_in["daily_reset_atomic_no_request_ddl"])
        self.assertTrue(sign_in["daily_reset_replay_rollback_and_missing_schema_covered"])
        self.assertTrue(sign_in["daily_reset_historical_date_ambiguity_documented"])


if __name__ == "__main__":
    unittest.main()
