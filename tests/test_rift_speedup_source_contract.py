from pathlib import Path


def test_rift_speedup_handler_uses_application():
    source = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/rift/presentation/rift_commands.py').read_text(encoding="utf-8")
    assert "rift_application.speedup(" in source
    assert "rift_application.execute_legacy_call" not in source
    assert "RiftSpeedupService" not in source
    assert "_rift_speedup_service" not in source
