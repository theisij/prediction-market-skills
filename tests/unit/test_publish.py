"""Tests for pmskills.publish, with the Hugging Face API mocked."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import polars as pl
import pytest

from pmskills import publish as pub
from pmskills.download.logs import sha256
from pmskills.paths import DataPaths

CARD = """---
license: cc-by-nc-4.0
configs:
- config_name: '2026-10-31'
  data_files: classification_2026-10-31.parquet
  default: true
- config_name: '2026-09-30'
  data_files: classification_2026-09-30.parquet
---

# Title

The files currently span January 2023 through October 2026. Resolved through December 31, 2025.

```python
df = pl.read_parquet("hf://datasets/X/classification_2026-10-31.parquet")
ds = load_dataset("X", "2026-10-31", split="train")
```

| Month-end | Accounts |
|---|---:|
| 2025-12-31 | 1,727,593 |
| 2026-10-31 | 3,202,904 |

## Next
"""


@pytest.mark.unit
def test_configs_block_latest_first_and_default() -> None:
    """One config per month-end, newest first, only the newest the default."""
    block = pub.configs_block(["2026-09-30", "2026-10-31"])
    assert block.index("2026-10-31") < block.index("2026-09-30")
    assert block.count("default: true") == 1
    assert block.index("default: true") < block.index("2026-09-30")


@pytest.mark.unit
def test_table_dates() -> None:
    """The table lists the first month-end, each December and the latest."""
    ends = ["2023-01-31", "2023-11-30", "2023-12-31", "2024-12-31", "2025-01-31"]
    assert pub.table_dates(ends) == ["2023-01-31", "2023-12-31", "2024-12-31", "2025-01-31"]


@pytest.mark.unit
def test_update_card_changes_only_the_dynamic_parts() -> None:
    """A new month-end changes configs, examples, period and table; the rest of the text stays."""
    ends = ["2025-12-31", "2026-09-30", "2026-10-31", "2026-11-30"]
    new = pub.update_card(CARD, ends, {"2026-11-30": 3_300_000})
    assert (
        "- config_name: '2026-11-30'\n  data_files: classification_2026-11-30.parquet\n  default: true"
        in new
    )
    assert new.count("default: true") == 1
    assert "classification_2026-10-31.parquet" in new  # its own config
    assert 'pl.read_parquet("hf://datasets/X/classification_2026-11-30.parquet")' in new
    assert 'load_dataset("X", "2026-11-30"' in new
    assert "January 2023 through November 2026." in new
    assert "Resolved through December 31, 2025." in new
    assert "| 2025-12-31 | 1,727,593 |\n| 2026-11-30 | 3,300,000 |\n\n## Next" in new
    assert new.split("# Title")[1].count("2026-10-31") == 0
    assert pub.update_card(new, ends, {"2026-11-30": 3_300_000}) == new


@pytest.mark.unit
def test_update_card_refuses_a_card_without_its_parts() -> None:
    """A card that lost the table is not guessed at."""
    with pytest.raises(pub.PublishError):
        pub.update_card(CARD.replace("| Month-end | Accounts |", "| x |"), ["2026-10-31"], {})


@pytest.mark.unit
def test_hub_hashes_reads_the_lfs_sha(tmp_path: Path) -> None:
    """Classification files with LFS info are listed by name; other files are not."""
    api = MagicMock()
    api.list_repo_tree.return_value = [
        SimpleNamespace(path="classification_2026-10-31.parquet", lfs=SimpleNamespace(sha256="ab")),
        SimpleNamespace(path="README.md", lfs=None),
    ]
    assert pub.hub_hashes(api) == {"classification_2026-10-31.parquet": "ab"}


@pytest.mark.unit
def test_accounts_counts_rows(tmp_path: Path) -> None:
    """The row count of a Parquet file."""
    pl.DataFrame({"a": [1, 2, 3]}).write_parquet(tmp_path / "f.parquet")
    assert pub.accounts(tmp_path / "f.parquet") == 3


def setup(tmp_path: Path, status: str = "PASS", hub: dict | None = None):  # noqa: ANN202
    """Data folder with two classification files, a validation report of `status` recording
    them, and a mocked hub holding the files of `hub` (name -> sha256) and the card."""
    paths = DataPaths(tmp_path)
    paths.processed_dir.mkdir(parents=True)
    paths.validation_dir.mkdir(parents=True)
    outputs = {}
    for d in ["2026-09-30", "2026-10-31"]:
        f = paths.processed_dir / f"classification_{d}.parquet"
        pl.DataFrame({"a": list(range(int(d[5:7])))}).write_parquet(f)
        outputs[f.name] = {"sha256": sha256(str(f)), "size": 1, "mtime_ns": 1}
    (paths.validation_dir / "latest.json").write_text(
        json.dumps({"status": status, "outputs": outputs})
    )
    card = tmp_path / "README.md"
    both = {"2026-09-30": 9, "2026-10-31": 10}
    card.write_text(pub.update_card(CARD, ["2026-09-30", "2026-10-31"], both))
    api = MagicMock()
    shas = hub if hub is not None else {}
    api.list_repo_tree.return_value = [
        SimpleNamespace(path=n, lfs=SimpleNamespace(sha256=s)) for n, s in shas.items()
    ]
    api.hf_hub_download.return_value = str(card)
    return paths, api, {n: o["sha256"] for n, o in outputs.items()}


@pytest.mark.unit
def test_publish_uploads_the_missing_file_and_the_card(tmp_path: Path) -> None:
    """A file the hub lacks goes up with the card in one commit; the file the hub has stays."""
    paths, api, sha = setup(tmp_path)
    api.list_repo_tree.return_value = [
        SimpleNamespace(
            path="classification_2026-09-30.parquet",
            lfs=SimpleNamespace(sha256=sha["classification_2026-09-30.parquet"]),
        )
    ]
    assert pub.publish(paths, api) == ["classification_2026-10-31.parquet"]
    ops = api.create_commit.call_args.args[1]
    assert [o.path_in_repo for o in ops] == ["classification_2026-10-31.parquet", "README.md"]


@pytest.mark.unit
def test_publish_with_nothing_new_uploads_nothing(tmp_path: Path) -> None:
    """Every file on the hub with the recorded SHA-256 and the card current: no commit."""
    paths, api, sha = setup(tmp_path)
    api.list_repo_tree.return_value = [
        SimpleNamespace(path=n, lfs=SimpleNamespace(sha256=s)) for n, s in sha.items()
    ]
    assert pub.publish(paths, api) == []
    api.create_commit.assert_not_called()


@pytest.mark.unit
def test_publish_dry_run_sends_nothing(tmp_path: Path) -> None:
    """`dry_run` returns the files to upload without a commit."""
    paths, api, _ = setup(tmp_path)
    assert len(pub.publish(paths, api, dry_run=True)) == 2
    api.create_commit.assert_not_called()


@pytest.mark.unit
def test_publish_refuses_without_a_pass(tmp_path: Path) -> None:
    """A FAIL, or no report at all, refuses before the hub is asked."""
    paths, api, _ = setup(tmp_path, status="FAIL")
    with pytest.raises(pub.PublishError, match="not a PASS"):
        pub.publish(paths, api)
    (paths.validation_dir / "latest.json").unlink()
    with pytest.raises(pub.PublishError, match="not a PASS"):
        pub.publish(paths, api)
    api.create_commit.assert_not_called()


@pytest.mark.unit
def test_publish_refuses_a_file_changed_since_validation(tmp_path: Path) -> None:
    """A file whose SHA-256 differs from the report's, or that is not in it, is not uploaded."""
    paths, api, _ = setup(tmp_path)
    pl.DataFrame({"a": [9, 9]}).write_parquet(
        paths.processed_dir / "classification_2026-10-31.parquet"
    )
    with pytest.raises(pub.PublishError, match="not the file validated"):
        pub.publish(paths, api)
    api.create_commit.assert_not_called()
    latest = paths.validation_dir / "latest.json"
    latest.write_text(json.dumps({"status": "PASS", "outputs": {}}))
    with pytest.raises(pub.PublishError, match="not the file validated"):
        pub.publish(paths, api)
