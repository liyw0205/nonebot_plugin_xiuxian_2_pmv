from __future__ import annotations

from pathlib import Path
from typing import Any

from ...infrastructure.database import DatabaseUnitOfWork
from .data import (
    CATEGORY_NAMES,
    SkinDefinition,
    find_skin,
    load_skins,
    resolve_category,
    skin_title_bindings,
    sorted_skins,
)
from .domain import SkinOperationResult, reject
from .repository import SkinRepository


class SkinApplication:
    """Skin inventory, equipment and reward use cases backed by ``player_db``."""

    def __init__(
        self,
        database: str | Path,
        *,
        repository: SkinRepository | None = None,
    ) -> None:
        self.database = str(database)
        self.repository = repository or SkinRepository()

    # ------------------------------------------------------------------
    # Catalog and reads
    # ------------------------------------------------------------------
    def catalog(self) -> tuple[SkinDefinition, ...]:
        return sorted_skins()

    def resolve(self, reference: Any) -> SkinDefinition | None:
        return find_skin(reference)

    def get_state(self, user_id: str) -> dict[str, Any]:
        user_id = str(user_id).strip()
        if not user_id or not Path(self.database).is_file():
            return {"owned": (), "equipped": {}, "schema_missing": True}
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if not self.repository.schema_ready(uow):
                return {"owned": (), "equipped": {}, "schema_missing": True}
            owned = self.repository.unlocked_ids(uow, user_id)
            equipped = self.repository.equipped_map(uow, user_id)
        return {
            "owned": tuple(sorted(owned)),
            "equipped": dict(equipped),
            "schema_missing": False,
        }

    def equipped_skin(self, user_id: str, category: str) -> SkinDefinition | None:
        """Missing schema falls back; unknown database failures propagate."""
        if category not in CATEGORY_NAMES or not Path(self.database).is_file():
            return None
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            if not self.repository.schema_ready(uow):
                return None
            equipped = self.repository.equipped_map(uow, str(user_id))
        skin_id = equipped.get(category)
        if skin_id is None:
            return None
        skin = load_skins().get(skin_id)
        if skin is None or category not in skin.effects:
            return None
        return skin

    # ------------------------------------------------------------------
    # Title reward auto-grant
    # ------------------------------------------------------------------
    def sync_title_rewards(self, user_id: str) -> tuple[int, ...]:
        """Grant skins bound to titles the player already unlocked.

        Reads the title slice's ``title.unlocked`` JSON in the same player
        database.  Missing title tables (fresh installs, isolated tests) are
        treated as no unlocks rather than an error, and repeated calls are
        idempotent through the ``skin_unlocks`` primary key.
        """
        user_id = str(user_id).strip()
        if not user_id or not Path(self.database).is_file():
            return ()
        catalog = load_skins()
        if not catalog:
            return ()
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if not self.repository.schema_ready(uow):
                return ()
            unlocked_titles = self.repository.title_unlocked_ids(uow, user_id)
            if not unlocked_titles:
                return ()
            owned = self.repository.unlocked_ids(uow, user_id)
            granted: dict[int, str] = {}
            for skin in sorted(catalog.values(), key=lambda item: item.id):
                if skin.id in owned or not skin.title_rewards:
                    continue
                matched = [binding for binding in skin_title_bindings(skin) if binding in unlocked_titles]
                if not matched:
                    continue
                source = f"title:{matched[0]}"
                self.repository.add_unlock(uow, user_id, skin.id, source)
                granted[skin.id] = source
            for skin_id, source in granted.items():
                self.repository.verify_unlock(uow, user_id, skin_id, source)
            return tuple(granted)

    def inventory(
        self,
        user_id: str,
        *,
        sync_titles: bool = True,
        sync_rewards: bool = True,
        game_database: str | Path | None = None,
    ) -> dict[str, Any]:
        granted: tuple[int, ...] = ()
        if sync_titles:
            granted = self.sync_title_rewards(user_id)
        reward_granted: tuple[int, ...] = ()
        if sync_rewards:
            from .activity_rewards import sync_activity_rewards, sync_collection_rewards

            reward_granted = tuple(dict.fromkeys((
                *sync_activity_rewards(self, user_id, game_database=game_database),
                *sync_collection_rewards(self, user_id),
            )))
            granted = tuple(dict.fromkeys((*granted, *reward_granted)))
        state = self.get_state(user_id)
        state["title_granted"] = granted
        return state

    def integral_balances(self, user_id: str) -> dict[str, int | None]:
        balances: dict[str, int | None] = {"boss_integral": None, "tower_score": None}
        if not Path(self.database).is_file():
            return balances
        with DatabaseUnitOfWork(self.database, read_only=True) as uow:
            for currency in balances:
                balances[currency] = self.repository.integral_balance(uow, currency, str(user_id))
        return balances

    def _previous(self, uow, operation_id, user_id, action, skin_id, source):
        if operation_id is None:
            return None
        return self.repository.get_operation(
            uow, operation_id, user_id=user_id, action=action, skin_id=skin_id, source=source,
        )

    def _record(self, uow, operation_id, user_id, action, skin_id, source, result):
        if operation_id is not None:
            self.repository.record_operation(
                uow, operation_id=operation_id, user_id=user_id, action=action,
                skin_id=skin_id, source=source, result=result,
            )
        return result

    # ------------------------------------------------------------------
    # Unlock sources
    # ------------------------------------------------------------------
    def grant_skin(
        self,
        *,
        operation_id: str,
        user_id: str,
        skin_ref: Any,
        source: str = "admin",
    ) -> SkinOperationResult:
        """Idempotently unlock a skin for admin/activity reward callers."""
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        source = str(source or "admin").strip() or "admin"
        skin = find_skin(skin_ref)
        if skin is None:
            return SkinOperationResult("unknown_skin", reason="unknown_skin")
        if not operation_id or not user_id:
            return SkinOperationResult(
                "validation_error", skin.id, skin.name, reason="operation_and_user_required"
            )
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if not self.repository.schema_ready(uow):
                return SkinOperationResult(
                    "schema_missing", skin.id, skin.name, reason="skin_schema_missing"
                )
            previous = self._previous(uow, operation_id, user_id, "grant", skin.id, source)
            if previous is not None:
                return previous
            if skin.id in self.repository.unlocked_ids(uow, user_id):
                return self._record(uow, operation_id, user_id, "grant", skin.id, source, SkinOperationResult(
                    "already_owned", skin.id, skin.name, reason="skin_already_owned"
                ))
            self.repository.add_unlock(uow, user_id, skin.id, source)
            result = SkinOperationResult("applied", skin.id, skin.name)
            self._record(uow, operation_id, user_id, "grant", skin.id, source, result)
            self.repository.verify_unlock(uow, user_id, skin.id, source)
            return result

    def exchange_skin(
        self,
        *,
        operation_id: str,
        user_id: str,
        skin_ref: Any,
    ) -> SkinOperationResult:
        """Atomically spend world-boss or tower score for a skin."""
        operation_id, user_id = str(operation_id).strip(), str(user_id).strip()
        skin = find_skin(skin_ref)
        if skin is None:
            return SkinOperationResult("unknown_skin", reason="unknown_skin")
        if not operation_id or not user_id:
            return SkinOperationResult(
                "validation_error", skin.id, skin.name, reason="operation_and_user_required"
            )
        currency = skin.exchange_currency
        cost = skin.exchange_cost
        source = f"exchange:{currency}"
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if not self.repository.schema_ready(uow):
                return SkinOperationResult(
                    "schema_missing", skin.id, skin.name, reason="skin_schema_missing"
                )
            previous = self._previous(uow, operation_id, user_id, "exchange", skin.id, source)
            if previous is not None:
                return previous
            if not skin.exchange:
                return self._record(uow, operation_id, user_id, "exchange", skin.id, source, SkinOperationResult(
                    "not_exchangeable", skin.id, skin.name, reason="skin_not_exchangeable",
                ))
            owned = self.repository.unlocked_ids(uow, user_id)
            if skin.id in owned:
                return self._record(uow, operation_id, user_id, "exchange", skin.id, source, SkinOperationResult(
                    "already_owned", skin.id, skin.name, reason="skin_already_owned"
                ))
            balance = self.repository.integral_balance(uow, currency, user_id)
            if balance is None:
                return self._record(uow, operation_id, user_id, "exchange", skin.id, source, SkinOperationResult(
                    "insufficient",
                    skin.id,
                    skin.name,
                    reason="integral_account_missing",
                    data={"currency": currency, "cost": cost, "balance": 0},
                ))
            if balance < cost:
                return self._record(uow, operation_id, user_id, "exchange", skin.id, source, SkinOperationResult(
                    "insufficient",
                    skin.id,
                    skin.name,
                    reason="integral_insufficient",
                    data={"currency": currency, "cost": cost, "balance": balance},
                ))
            if not self.repository.deduct_integral(
                uow, currency, user_id, cost, balance
            ):
                reject(f"{currency}_write_rejected", user_id)
            self.repository.add_unlock(uow, user_id, skin.id, source)
            remaining = balance - cost
            result = SkinOperationResult("applied", skin.id, skin.name, data={
                "currency": currency, "cost": cost, "balance": remaining,
            })
            self._record(uow, operation_id, user_id, "exchange", skin.id, source, result)
            self.repository.verify_unlock(uow, user_id, skin.id, source)
            if self.repository.integral_balance(uow, currency, user_id) != remaining:
                reject(f"{currency}_projection_rejected", user_id)
            return result

    # ------------------------------------------------------------------
    # Equipment
    # ------------------------------------------------------------------
    def equip_skin(
        self,
        user_id: str,
        skin_ref: Any,
        *,
        operation_id: str | None = None,
        only_category: str | None = None,
    ) -> SkinOperationResult:
        user_id = str(user_id).strip()
        operation_id = None if operation_id is None else str(operation_id).strip()
        skin = find_skin(skin_ref)
        if skin is None:
            return SkinOperationResult("unknown_skin", reason="unknown_skin")
        category_arg = resolve_category(only_category) if only_category else None
        if only_category is not None and category_arg is None:
            return SkinOperationResult("unknown_target", reason="unknown_category_or_skin")
        if category_arg is not None and category_arg not in skin.effect_categories:
            return SkinOperationResult(
                "invalid_category",
                skin.id, skin.name, reason="skin_category_not_supported",
                data={"supported": skin.effect_categories},
            )
        if not user_id or operation_id == "":
            return SkinOperationResult(
                "validation_error", skin.id, skin.name, reason="user_required"
            )
        target_cats = (category_arg,) if category_arg is not None else skin.effect_categories
        # source distinguishes single-category equip from full equip for replay integrity
        source = f"cat:{category_arg}" if category_arg is not None else ""
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if not self.repository.schema_ready(uow):
                return SkinOperationResult(
                    "schema_missing", skin.id, skin.name, reason="skin_schema_missing"
                )
            previous = self._previous(uow, operation_id, user_id, "equip", skin.id, source)
            if previous is not None:
                return previous
            owned = self.repository.unlocked_ids(uow, user_id)
            if skin.id not in owned:
                return self._record(uow, operation_id, user_id, "equip", skin.id, source, SkinOperationResult(
                    "not_owned", skin.id, skin.name, reason="skin_not_owned"
                ))
            equipped = self.repository.equipped_map(uow, user_id)
            unchanged = all(
                equipped.get(category) == skin.id for category in target_cats
            )
            if unchanged:
                return self._record(uow, operation_id, user_id, "equip", skin.id, source, SkinOperationResult(
                    "already_equipped",
                    skin.id,
                    skin.name,
                    data={"categories": tuple(target_cats)},
                ))
            expected = {**equipped, **{category: skin.id for category in target_cats}}
            for category in target_cats:
                self.repository.set_equipped(uow, user_id, category, skin.id)
            result = SkinOperationResult("applied", skin.id, skin.name, data={"categories": tuple(target_cats)})
            self._record(uow, operation_id, user_id, "equip", skin.id, source, result)
            if self.repository.equipped_map(uow, user_id) != expected:
                reject("skin_equipped_projection_rejected", user_id)
            return result

    def use_default_skin(
        self, user_id: str, target: Any = None, *, operation_id: str | None = None
    ) -> SkinOperationResult:
        """Cancel one category, a named skin, or every equipped skin."""
        user_id = str(user_id).strip()
        operation_id = None if operation_id is None else str(operation_id).strip()
        if not user_id or operation_id == "":
            return SkinOperationResult("validation_error", reason="user_required")
        raw_target = "" if target is None else str(target).strip()
        category = resolve_category(raw_target)
        skin = find_skin(raw_target) if raw_target and category is None else None
        if raw_target and category is None and skin is None:
            return SkinOperationResult("unknown_target", reason="unknown_category_or_skin")
        skin_id = skin.id if skin else 0
        source = f"category:{category}" if category else ("skin" if skin else "all")
        with DatabaseUnitOfWork(self.database, immediate=True) as uow:
            if not self.repository.schema_ready(uow):
                return SkinOperationResult("schema_missing", reason="skin_schema_missing")
            previous = self._previous(uow, operation_id, user_id, "default", skin_id, source)
            if previous is not None:
                return previous
            equipped = self.repository.equipped_map(uow, user_id)
            if not raw_target:
                changed = self.repository.clear_all_equipped(uow, user_id)
                result = SkinOperationResult(
                    "applied" if changed else "already_default",
                    reason="" if changed else "no_equipped_skin",
                    data={"cleared": changed},
                )
                expected = {}
            elif category is not None:
                changed = self.repository.clear_equipped(uow, user_id, category)
                result = SkinOperationResult(
                    "applied" if changed else "not_equipped",
                    category=category,
                    reason="" if changed else "category_not_equipped",
                    data={"cleared": changed},
                )
                expected = {cat: value for cat, value in equipped.items() if cat != category}
            else:
                affected = [cat for cat in skin.effect_categories if equipped.get(cat) == skin.id]
                if not affected:
                    return self._record(uow, operation_id, user_id, "default", skin_id, source, SkinOperationResult(
                        "not_equipped", skin.id, skin.name, reason="skin_not_equipped",
                    ))
                for cat in affected:
                    self.repository.clear_equipped(uow, user_id, cat)
                result = SkinOperationResult("applied", skin.id, skin.name, data={
                    "cleared": len(affected), "categories": tuple(affected),
                })
                expected = {cat: value for cat, value in equipped.items() if cat not in affected}
            self._record(uow, operation_id, user_id, "default", skin_id, source, result)
            if self.repository.equipped_map(uow, user_id) != expected:
                reject("skin_default_projection_rejected", user_id)
            return result


__all__ = ["SkinApplication"]
