# Xiuxian Adapter Vendor

This directory vendors the runtime source needed by `adapters/nonebot/event_bridge.py` for:

- `nonebot/adapter-qq`
- `nonebot/adapter-onebot`

The upstream packages keep their canonical module names under `nonebot.adapters.*`.
`adapters.nonebot.transport.configure_adapter_paths()` selects the runtime source while
keeping upstream canonical imports under `nonebot.adapters.*`.

Configure `adapter_source` in `infrastructure/config/main.py` or the Web configuration page:

- `vendor` (default): prefer bundled sources for local modification.
- `installed`: use only adapters installed in the active Python environment.
- `auto`: prefer installed adapters and fall back to bundled sources per adapter.

`adapters.nonebot.transport.diagnostics.get_adapter_diagnostics()` reports the requested
mode, effective source, imported file and version for OneBot and QQ.

Bundled upstream versions, licenses and local changes are recorded in each
vendor directory's `UPSTREAM` and `LICENSE` files.
