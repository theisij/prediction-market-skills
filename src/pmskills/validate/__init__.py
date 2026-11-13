"""Production checks of the data: `pmskills validate` runs CHECKS, in pipeline order, after every
build; a FAIL stops the pipeline and the publication. core.py runs them and writes the report; each
layer's checks are in its module. DEEP_CHECKS, the chain checks of the raw downloads, need the
Polygon node and run apart (`pmskills validate --deep`); raw.deep fails while they lack a PASS."""

from pmskills.validate import deep, markets, outputs, raw, trades
from pmskills.validate.core import Check

CHECKS: list[Check] = [
    Check("raw.units", "error", raw.month_scopes, raw.check_units),
    Check("raw.logs", "error", raw.month_scopes, raw.check_logs),
    Check("raw.months", "error", raw.range_scopes, raw.check_months),
    Check("raw.deep", "error", deep.gate_scopes, deep.check_gate),
    Check("markets.payoffs", "warn", markets.all_scope, markets.check_payoffs),
    Check("trades.reconcile", "error", trades.reconcile_scopes, trades.check_reconcile),
    Check("trades.rows", "error", trades.file_scopes, trades.check_rows),
    Check("trades.unmatched", "error", trades.all_scope, trades.check_unmatched),
    Check("trades.unmatched_rise", "error", trades.file_scopes, trades.check_unmatched_rise),
    Check("outputs.files", "error", outputs.all_scope, outputs.check_files),
    Check("outputs.rows", "error", outputs.file_scopes, outputs.check_rows),
    Check("outputs.monotone", "error", outputs.pair_scopes, outputs.check_monotone),
    Check("outputs.drift", "error", outputs.pair_scopes, outputs.check_drift),
]
