"""Production checks of the data: `pmskills validate` runs CHECKS, in pipeline order, after every
build; a FAIL stops the pipeline and the publication. core.py runs them and writes the report; each
layer's checks are in its module."""

from pmskills.validate import outputs, raw, trades
from pmskills.validate.core import Check

CHECKS: list[Check] = [
    Check("raw.units", "error", raw.month_scopes, raw.check_units),
    Check("raw.logs", "error", raw.month_scopes, raw.check_logs),
    Check("raw.months", "error", raw.range_scopes, raw.check_months),
    Check("trades.reconcile", "error", trades.reconcile_scopes, trades.check_reconcile),
    Check("trades.rows", "error", trades.file_scopes, trades.check_rows),
    Check("trades.unmatched", "warn", trades.file_scopes, trades.check_unmatched),
    Check("outputs.files", "error", outputs.all_scope, outputs.check_files),
    Check("outputs.rows", "error", outputs.file_scopes, outputs.check_rows),
    Check("outputs.monotone", "error", outputs.pair_scopes, outputs.check_monotone),
    Check("outputs.drift", "error", outputs.pair_scopes, outputs.check_drift),
]
