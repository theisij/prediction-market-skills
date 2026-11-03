"""Compare the exchange V1 fills from our node with the subgraph's, month by month (#44).

    python compare_subgraph_v1.py SUBGRAPH_DIR NODE_DIR [YYYY-MM ...] > compare.jsonl

SUBGRAPH_DIR holds the subgraph's typed days (interim/trades_exchange_v1/YYYY-MM/*.parquet, from
the removed `download trades`), NODE_DIR the node's converted units (interim/trades_v1/YYYY-MM/,
`process.fills.convert_v1_unit`); both have the ten columns the trade table reads. Without months,
every month of SUBGRAPH_DIR is compared. One JSON line per month, then a summary line.

The two sides are compared as multisets of whole rows (EXCEPT ALL), so a fill the subgraph lost or
merged shows even when its key (transactionHash, orderHash) repeats: the subgraph's record id is
that key, so two fills of one order in one transaction would be one record there. A row on one
side only is a field mismatch when its key is on the other side too, else a missing fill; up to 50
examples of each are printed.
"""

import json
import sys
from pathlib import Path

import duckdb

from pmskills.paths import sql_path

FIELDS = [
    "timestamp", "maker", "taker", "makerAssetId", "takerAssetId", "makerAmountFilled",
    "takerAmountFilled", "fee",
]  # fmt: skip
KEY = ["transactionHash", "orderHash"]
EXAMPLES = 50


def scan(folder: Path) -> str:
    """A DuckDB scan of the parquet files of `folder`, in the compared columns."""
    return f"select {', '.join(KEY + FIELDS)} from read_parquet({sql_path(folder / '*.parquet')})"


def compare_month(con: duckdb.DuckDBPyConnection, subgraph: Path, node: Path) -> dict:
    """Counts, one-sided rows and per-field mismatches of one month's fills."""
    con.execute(f"create or replace temp table s as {scan(subgraph)}")
    con.execute(f"create or replace temp table n as {scan(node)}")
    con.execute("create or replace temp table only_s as select * from s except all select * from n")
    con.execute("create or replace temp table only_n as select * from n except all select * from s")
    key = ", ".join(KEY)

    def one(sql: str) -> int:
        """The single integer `sql` returns."""
        row = con.execute(sql).fetchone()
        assert row is not None
        return row[0]

    def rows(sql: str) -> list[dict]:
        """The rows `sql` returns, as dicts."""
        cur = con.execute(sql)
        names = [d[0] for d in cur.description]
        return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]

    def duplicates(table: str) -> int:
        """The rows of `table` beyond one per key."""
        distinct = f"(select count(*) from (select distinct {key} from {table}))"
        return one(f"select count(*) - {distinct} from {table}")

    out = {
        "rows_subgraph": one("select count(*) from s"),
        "rows_node": one("select count(*) from n"),
        "duplicate_keys_subgraph": duplicates("s"),
        "duplicate_keys_node": duplicates("n"),
        "only_subgraph": one("select count(*) from only_s"),
        "only_node": one("select count(*) from only_n"),
    }
    for side, other, name in (("only_s", "n", "subgraph"), ("only_n", "s", "node")):
        missing = f"select * from {side} anti join {other} using ({key})"
        out[f"missing_on_other_side_{name}"] = one(f"select count(*) from ({missing})")
        out[f"examples_only_{name}"] = rows(f"{missing} order by {key} limit {EXAMPLES}")
    # rows on both sides under one key but differing: compare field by field on unique keys
    pairs = f"select * from only_s s join only_n n using ({key})"
    out["field_mismatches"] = {
        f: one(f"select count(*) from ({pairs}) where s.{f} is distinct from n.{f}")
        for f in FIELDS
    }
    out["examples_mismatch"] = rows(
        f"select {key}, " + ", ".join(f"s.{f} as {f}_subgraph, n.{f} as {f}_node" for f in FIELDS)
        + f" from only_s s join only_n n using ({key}) order by {key} limit {EXAMPLES}"
    )
    out["pass"] = out["only_subgraph"] == out["only_node"] == 0
    return out


def main() -> None:
    """Print one JSON line per month and a summary line."""
    subgraph_dir, node_dir = Path(sys.argv[1]), Path(sys.argv[2])
    months = sys.argv[3:] or sorted(d.name for d in subgraph_dir.glob("*-*") if d.is_dir())
    totals = {"months": 0, "rows_subgraph": 0, "rows_node": 0, "only_subgraph": 0, "only_node": 0}
    failed = []
    with duckdb.connect() as con:
        for month in months:
            node = node_dir / month
            if not node.is_dir():
                result = {"pass": False, "error": "no node units"}
            else:
                result = compare_month(con, subgraph_dir / month, node)
                for k in totals.keys() - {"months"}:
                    totals[k] += result[k]
            totals["months"] += 1
            if not result["pass"]:
                failed.append(month)
            print(json.dumps({"month": month, **result}, default=str), flush=True)
    print(json.dumps({"summary": totals, "failed_months": failed, "pass": not failed}))


if __name__ == "__main__":
    main()
