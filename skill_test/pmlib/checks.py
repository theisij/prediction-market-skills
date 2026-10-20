"""Comparisons of new results against reference results from the old notebook."""
from datetime import datetime
from pathlib import Path
import re

import polars as pl

# relative tolerance by dtype: Float32 sums depend on summation order at about 1e-7
# per term, so they are compared at 1e-5; Float64 at 1e-9
REL_TOL = {pl.Float32: 1e-5, pl.Float64: 1e-9}


def _float_state(c: pl.Expr) -> pl.Expr:
    """Classify a float value as null / nan / +inf / -inf / finite."""
    return (pl.when(c.is_null()).then(pl.lit("null"))
            .when(c.is_nan()).then(pl.lit("nan"))
            .when(c == float("inf")).then(pl.lit("+inf"))
            .when(c == float("-inf")).then(pl.lit("-inf"))
            .otherwise(pl.lit("finite")))


def compare_frames(new: pl.DataFrame, ref: pl.DataFrame, key, cols, label: str = "") -> pl.DataFrame:
    """Compare columns of two frames matched on `key`; one row per column.

    - dup_new / dup_ref: rows whose key is not unique (the join would inflate n_compared)
    - only_new / only_ref: keys present on one side only
    - n_diff: rows that differ beyond tolerance. Floats: values in different states
      (null / nan / inf / finite) always differ; two finite values differ when
      |new - ref| > tol * max(1, |ref|), tol 1e-5 if either side is Float32, else 1e-9.
      Other types: exact match (null equals null).
    - n_nonzero: rows with any difference at all (floats: finite values not exactly equal)
    - max_abs_diff, max_rel_diff: over rows where both values are finite
    - status: PASS if no duplicates, no one-sided keys and n_diff == 0
    """
    key = [key] if isinstance(key, str) else list(key)
    a = new.select(key + cols)
    b = ref.select(key + cols)
    dup_new = a.height - a.select(key).unique().height
    dup_ref = b.height - b.select(key).unique().height
    only_new = a.join(b.select(key), on=key, how="anti", nulls_equal=True).height
    only_ref = b.join(a.select(key), on=key, how="anti", nulls_equal=True).height
    m = a.join(b, on=key, how="inner", suffix="_ref", nulls_equal=True)

    rows = []
    for c in cols:
        x, y = pl.col(c), pl.col(f"{c}_ref")
        tx, ty = m.schema[c], m.schema[f"{c}_ref"]
        if tx.is_float() or ty.is_float():
            tol = REL_TOL[pl.Float32] if pl.Float32 in (tx, ty) else REL_TOL[pl.Float64]
            xf, yf = x.cast(pl.Float64), y.cast(pl.Float64)
            sx, sy = _float_state(xf), _float_state(yf)
            both_finite = (sx == "finite") & (sy == "finite")
            absd = pl.when(both_finite).then((xf - yf).abs())
            reld = pl.when(both_finite).then((xf - yf).abs() / pl.max_horizontal(pl.lit(1.0), yf.abs()))
            res = m.select(
                ((sx != sy) | (reld > tol).fill_null(False)).sum().alias("n_diff"),
                ((sx != sy) | (absd > 0).fill_null(False)).sum().alias("n_nonzero"),
                absd.max().alias("max_abs_diff"),
                reld.max().alias("max_rel_diff"),
            )
            tol_txt = f"rel {tol:g}"
        else:
            numeric = tx.is_numeric() and ty.is_numeric()
            neq = x.ne_missing(y)
            absd = (x.cast(pl.Float64) - y.cast(pl.Float64)).abs() if numeric else pl.lit(None, pl.Float64)
            res = m.select(neq.sum().alias("n_diff"), neq.sum().alias("n_nonzero"),
                           absd.max().alias("max_abs_diff"), pl.lit(None, pl.Float64).alias("max_rel_diff"))
            tol_txt = "exact"
        n_diff = int(res["n_diff"][0])
        ok = dup_new == 0 and dup_ref == 0 and only_new == 0 and only_ref == 0 and n_diff == 0
        rows.append({"check": label, "column": c, "status": "PASS" if ok else "FAIL", "tolerance": tol_txt,
                     "n_new": a.height, "n_ref": b.height, "dup_new": dup_new, "dup_ref": dup_ref,
                     "only_new": only_new, "only_ref": only_ref, "n_compared": m.height,
                     "n_diff": n_diff, "n_nonzero": int(res["n_nonzero"][0]),
                     "max_abs_diff": res["max_abs_diff"][0], "max_rel_diff": res["max_rel_diff"][0]})
    return pl.DataFrame(rows, schema_overrides={"max_abs_diff": pl.Float64, "max_rel_diff": pl.Float64})


def scalar_check(label: str, value, target) -> dict:
    """One row for a single-number check against a target."""
    return {"check": label, "value": value, "target": target,
            "status": "PASS" if value == target else "FAIL"}


def input_manifest(inputs: dict) -> pl.DataFrame:
    """Size and modification time of every input file, saved with each stage's checks,
    so a silently replaced input (e.g. a re-run classifier) shows up."""
    rows = []
    for name, p in inputs.items():
        p = Path(p)
        st = p.stat()
        rows.append({"input": name, "file": p.name, "bytes": st.st_size,
                     "modified": datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S")})
    return pl.DataFrame(rows)


def parse_regression_tex(path) -> list:
    """Old regression tables written with clean_reg_result(...).to_latex() (one column per spec,
    rows ('var', 'coef') / ('var', 't_stat'), nobs, r2) -> one dict per spec for the spec's
    first regressor after the intercept: period (or None), dep, regressor, coef, t, nobs, r2."""
    lines = Path(path).read_text().splitlines()
    head = [l for l in lines if l.startswith("spec &")][0]
    specs = [s.strip().rstrip("\\").strip().replace(r"\_", "_").replace(r"\textasciitilde \space", "~")
             for s in head.split(" & ")[1:]]
    rows = {}
    for l in lines:
        m = re.match(r"\('(.+)', '(coef|t_stat)'\) & (.*)\\\\", l)
        if m:
            rows[(m.group(1), m.group(2))] = [c.strip() for c in m.group(3).split("&")]
        for k in ("nobs", "r2"):
            if l.startswith(k + " &"):
                rows[(k, "")] = [c.strip() for c in l[len(k) + 2:].rstrip("\\").split("&")]
    out = []
    for j, s in enumerate(specs):
        period = None
        if ": " in s:
            period, s = s.split(": ", 1)
        dep, rhs = [x.strip() for x in s.split("~")]
        reg = [t.strip() for t in rhs.split("+")][1]
        out.append({"period": period, "dep": dep, "regressor": reg,
                    "coef": float(rows[(reg, "coef")][j]), "t": float(rows[(reg, "t_stat")][j]),
                    "nobs": int(float(rows[("nobs", "")][j])), "r2": float(rows[("r2", "")][j])})
    return out
