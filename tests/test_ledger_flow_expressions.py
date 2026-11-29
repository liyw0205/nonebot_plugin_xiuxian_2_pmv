import tempfile
import unittest
from pathlib import Path

from nonebot_plugin_xiuxian_2.core.errors import DomainError
from nonebot_plugin_xiuxian_2.features.economy_ledger.flow_expressions import flow_delta_expressions
from nonebot_plugin_xiuxian_2.infrastructure.database import DatabaseUnitOfWork


class LedgerFlowExpressionsTests(unittest.TestCase):
    def test_real_aggregate_matches_legacy_sql_including_numeric_failure_details(self):
        legacy = {
            "stone": {
                "in": 'COALESCE(xiuxian_int_sum(CASE WHEN xiuxian_int_cmp("stone_delta",0,1,\'stone_delta\',\'ledger\')>0 THEN "stone_delta" ELSE 0 END,\'stone_delta\',\'ledger\'),0)',
                "out": 'xiuxian_int_abs(COALESCE(xiuxian_int_sum(CASE WHEN xiuxian_int_cmp("stone_delta",0,1,\'stone_delta\',\'ledger\')<0 THEN "stone_delta" ELSE 0 END,\'stone_delta\',\'ledger\'),0))',
                "net": 'COALESCE(xiuxian_int_sum("stone_delta",\'stone_delta\',\'ledger\'),0)',
            },
            "contribution": {
                "in": 'COALESCE(xiuxian_int_sum(CASE WHEN xiuxian_int_cmp("sect_contribution_delta",0)>0 THEN "sect_contribution_delta" ELSE 0 END),0)',
                "out": 'xiuxian_int_abs(COALESCE(xiuxian_int_sum(CASE WHEN xiuxian_int_cmp("sect_contribution_delta",0)<0 THEN "sect_contribution_delta" ELSE 0 END),0))',
                "net": 'COALESCE(xiuxian_int_sum("sect_contribution_delta"),0)',
            },
        }
        for values in ((1, -2, 0, None), (str(10**80), str(-10**79)), ("1e30", "-2e29"), ("invalid",)):
            with tempfile.TemporaryDirectory() as directory, DatabaseUnitOfWork(Path(directory) / "ledger.db") as uow:
                uow.execute("CREATE TABLE economy_log(stone_delta,sect_contribution_delta)")
                uow.executemany("INSERT INTO economy_log VALUES(?,?)", [(value, value) for value in values])
                for asset in ("stone", "contribution"):
                    field = "stone_delta" if asset == "stone" else "sect_contribution_delta"
                    for scope in ("base", "filtered"):
                        for key, expression in legacy[asset].items():
                            with self.subTest(values=values, asset=asset, scope=scope, key=key):
                                def execute(sql):
                                    try:
                                        return uow.query_one(f"SELECT {sql} AS value FROM economy_log f")
                                    except DomainError as exc:
                                        return exc.code, exc.details
                                actual = flow_delta_expressions({field}, asset=asset, scope=scope)[key]
                                self.assertEqual(execute(actual), execute(expression))

    def test_missing_columns_and_fixed_whitelist(self):
        for asset in ("stone", "contribution"):
            for scope in ("base", "filtered"):
                self.assertEqual(set(flow_delta_expressions(set(), asset=asset, scope=scope).values()), {"0"})
        for asset, scope in (("stone; DROP", "base"), ("stone", "custom_alias")):
            with self.assertRaises(ValueError):
                flow_delta_expressions(set(), asset=asset, scope=scope)
