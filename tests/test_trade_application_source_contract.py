from pathlib import Path


def test_trade_application_does_not_construct_legacy_repository_by_default():
    source = (Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2/features/trade/application.py").read_text(encoding="utf-8")
    assert "repository=repository, feature=\"trade\"" in source
    assert "repository or LegacyTradeFeatureRepository" not in source


def test_legacy_auction_session_service_is_confined_to_rollback_adapter():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2"
    repository = (root / "features/trade/repository.py").read_text(encoding="utf-8")
    compatibility = (root / "compatibility/legacy_trade_auction_sessions.py").read_text(encoding="utf-8")
    transaction_service = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/transaction_service.py').read_text(encoding="utf-8")

    assert "AuctionSessionService" not in repository
    assert "LegacyTradeAuctionSessionAdapter" in repository
    assert "AuctionSessionService" in compatibility
    assert "AuctionSessionStartSqlRepository" in compatibility
    assert "AuctionSettlementSqlRepository" in compatibility
    assert "transaction_service" not in compatibility
    assert "class AuctionSessionService" not in transaction_service


def test_legacy_settlement_adapter_uses_feature_repository_without_old_dependencies():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2"
    source = (root / "features/auction/settlement.py").read_text(encoding="utf-8")

    assert "AuctionSettlementSqlRepository" in source
    assert "_auction_dependencies" not in source
    assert "transaction_service" not in source


def test_legacy_auction_bid_adapter_uses_feature_repository_without_old_trade_repository():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2"
    source = (root / "features/auction/repository.py").read_text(encoding="utf-8")
    trade_facade = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(
        encoding="utf-8"
    )

    assert "AuctionBidSqlRepository" in source
    assert "features.trade.trade_repository" not in source
    assert "TradeRepository(" not in source
    assert "auction_repository=_auction_bid_repository" in trade_facade


def test_xianshi_purchase_default_and_compatibility_paths_are_feature_owned():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2"
    application = (root / "features/trade/application.py").read_text(encoding="utf-8")
    repository = (root / "features/trade/repository.py").read_text(encoding="utf-8")
    purchase = (root / "features/trade/xianshi_purchase_repository.py").read_text(
        encoding="utf-8"
    )

    assert "self.xianshi_purchase_repository.purchase(" in application
    assert "features.trade.trade_repository" not in application
    assert "XianshiPurchaseSqlRepository" in repository
    assert "TradeRepository" not in repository
    assert "class XianshiPurchaseSqlRepository" in purchase
    assert "DatabaseUnitOfWork(self.database, immediate=True)" in purchase


def test_xianshi_queries_are_feature_owned_and_read_only():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2"
    application = (root / "features/trade/application.py").read_text(encoding="utf-8")
    repository = (root / "features/trade/xianshi_query_repository.py").read_text(
        encoding="utf-8"
    )
    facade = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")

    assert "XianshiQuerySqlRepository" in application
    assert "self.xianshi_query_repository.get_items(" in application
    assert "DatabaseUnitOfWork(self.database, read_only=True)" in repository
    assert "CREATE TABLE" not in repository
    assert facade.count("xianshi_repository.get_xianshi_items(") == 0
    for argument in ("goods_type=item_type", "user_id=user_id", "listing_id=xianshi_id"):
        assert f"trade_application.xianshi_get_items({argument})" in facade
    assert "self.xianshi_query_repository.minimum_prices(names)" in application
    assert "trade_application.xianshi_minimum_prices(" in facade


def test_trade_facade_keeps_legacy_schema_import_explicit_and_out_of_runtime_graph():
    root = Path(__file__).parents[1] / "nonebot_plugin_xiuxian_2"
    facade = ((Path(__file__).parents[1]) / 'nonebot_plugin_xiuxian_2/features/trade/presentation/trade_commands.py').read_text(encoding="utf-8")
    adapter = (root / "compatibility/legacy_xianshi_schema.py").read_text(encoding="utf-8")

    assert "from .repository import TradeRepository" not in facade
    assert "xianshi_repository = TradeRepository(" not in facade
    assert "LegacyXianshiSchemaAdapter" in facade
    assert "LegacyXianshiSchemaAdapter" in adapter
    assert "from ..features.trade.trade_repository import TradeRepository" in adapter
    assert "bind_auction_repository(_auction_bid_repository, _auction_session_service)" in facade
