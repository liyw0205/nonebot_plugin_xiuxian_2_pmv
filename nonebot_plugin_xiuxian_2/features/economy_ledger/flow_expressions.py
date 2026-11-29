"""Fixed exact-integer aggregates for ledger currency projections."""
from __future__ import annotations


def flow_delta_expressions(columns: set[str], *, asset: str = "stone", scope: str = "base") -> dict[str, str]:
    if asset not in {"stone", "contribution"} or scope not in {"base", "filtered"}:
        raise ValueError("unsupported flow expression projection")
    field = "stone_delta" if asset == "stone" else "sect_contribution_delta"
    if field not in columns:
        return dict.fromkeys(("in", "out", "net", "gross"), "0")
    value = f'f."{field}"' if scope == "filtered" else f'"{field}"'
    # Stone validates with its strict ledger context; contribution retains
    # its original permissive cmp/sum call shapes.
    comparison = ",1,'stone_delta','ledger'" if asset == "stone" else ""
    context = ",'stone_delta','ledger'" if asset == "stone" else ""
    incoming = f"COALESCE(xiuxian_int_sum(CASE WHEN xiuxian_int_cmp({value},0{comparison})>0 THEN {value} ELSE 0 END{context}),0)"
    outgoing = f"xiuxian_int_abs(COALESCE(xiuxian_int_sum(CASE WHEN xiuxian_int_cmp({value},0{comparison})<0 THEN {value} ELSE 0 END{context}),0))"
    return {
        "in": incoming,
        "out": outgoing,
        "net": f"COALESCE(xiuxian_int_sum({value}{context}),0)",
        "gross": f"COALESCE(xiuxian_int_sum(xiuxian_int_abs({value}{context})),0)",
    }
