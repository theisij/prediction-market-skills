# Data integrity report: Polymarket exchange-V2 `OrderFilled`, week of 2026-07-13

Written for the proof of concept of our node (#42). Its scripts now live in `validation/` and
`../slurm/` (`collector/fetch.py` is `validation/fetch_range.py`, `run_week.sbatch` is
`slurm/extract_week.sbatch`).

**Conclusion.** The week was extracted from a self-hosted Polygon PoS mainnet node (Bor v2.10.3)
restored from a PublicNode snapshot. It is complete, has no duplicates, is decoded correctly and
reproduces exactly. The chain data is authentic: the Merkle roots that Polygon's validators committed
to Ethereum for every block of the week match roots recomputed from our headers, and the headers'
receipt commitments match the receipts our events come from. Of the 19 checks below, 18 pass, none
fail, and one cannot be performed: the snapshot's SHA-256, because PublicNode publishes none.

Machine-readable results: `validation/results/week_20260713/*.json`. Reproducibility manifest:
`validation/results/week_20260713/run_manifest.json`. Code: `validation/` (`run_validation.sh` runs
everything), branch `polygon-rpc-poc`.

## Scope

| Item | Value |
|---|---|
| Chain | Polygon PoS mainnet, chain id 137 |
| Interval (UTC) | 2026-07-13 00:00:00 to 2026-07-20 00:00:00, end exclusive |
| Blocks, inclusive | 90,130,537 to 90,533,734 (403,198 blocks) |
| Boundary timestamps | 90,130,536: 1783900799 (before); 90,130,537: 1783900801; 90,533,734: 1784505598; 90,533,735: 1784505600 (after) |
| Event | `OrderFilled(bytes32 indexed orderHash, address indexed maker, address indexed taker, uint8 side, uint256 tokenId, uint256 makerAmountFilled, uint256 takerAmountFilled, uint256 fee, bytes32 builder, bytes32 metadata)`, topic0 `0xd543adfd…84d8ee` (recomputed from the signature) |
| Contracts | CTF exchange V2 `0xE111180000d2663C0091e4f400237545B87B996B`; NegRisk exchange V2 `0xe2222d279d744050d28e00520010520000310F59`; Protocol V2 proxy `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa` (same event, kept and labelled separately) |
| Events | 38,147,616: CTF V2 31,622,327; NegRisk V2 6,287,150; Protocol V2 proxy 238,139 |
| Duplicates / missing intervals | 0 / 0 |

Sources for the contracts and ABI: the address table in the README of `github.com/Polymarket/ctf-exchange-v2`
and `src/exchange/interfaces/ITrading.sol` (repo commit `ccc0596`). The wzsg collector uses the same two
exchange addresses and topic0.

## Summary of checks

| # | Check | Status | Evidence |
|---|---|---|---|
| 1a | Snapshot SHA-256 against a published checksum | NOT VERIFIED | PublicNode publishes no checksum (none on the snapshot page or in HTTP headers), and the archive was streamed into extraction, not kept |
| 1b | Archive integrity | PASS | Every byte received (2,922,810,195,156 and 3,761,082,277,037 bytes, matching the server); the lz4 frames carry content checksums, which `lz4 -d` verifies; `lz4 \| tar` under `pipefail` ended with exit 0 (Slurm jobs 3822121, 3822120 COMPLETED 0:0) |
| 1c | Bor reads the restored database | PASS | Blocks 0 to 96,030,684 in the freezer (offset 0) plus the most recent blocks in the key-value store; served every query below |
| 1d | Node syncs beyond the snapshot height | PASS | Online, the node executed blocks from its state head 96,120,677 on and stored 28 new blocks past the snapshot's header head (96,120,699 to 96,120,726); all 28 hashes equal drpc's; no bad block |
| 2a | Block hash and receiptsRoot against two independent Polygon RPCs | PASS | 1,000 seeded blocks (first and last included) × drpc and Tenderly: 0 mismatches, 0 errors |
| 2b | Ethereum checkpoint commitments | PASS | All 561 checkpoints covering the week (blocks 90,130,342 to 90,534,309), read from two Ethereum RPCs, which agree; every root equals the root recomputed from our headers, both in Python and with Bor's `bor_getRootHash` |
| 3 | Receipts-root reconstruction | PASS | 252 blocks (200 random, the 50 with the most events, the first and the last), 35,951 receipts: trie root equals the header's receiptsRoot in every block |
| 4a | Every block in exactly one successful interval | PASS | A: 404 intervals; B: 4,032 intervals; both tile 90,130,537 to 90,533,734 with no gap or overlap; 0 failed intervals |
| 4b | Output files match the manifest | PASS | Every interval file's SHA-256 and row count equal its manifest record; no unlisted files |
| 4c | No exchange's events lost from a block | PASS | logsBloom of all 403,198 headers: every block with events has the topic and each of its exchanges' addresses in its bloom; the 34,565 blocks whose bloom also matches an exchange with no captured event there (3 without events, 34,562 alongside another exchange's events) were re-read through receipts, and none hides an event |
| 5 | Event uniqueness and validity | PASS | 0 duplicate (transaction_hash, log_index); 0 events outside their interval or the week; 0 unexpected contracts; 0 wrong topic0 or topic counts; 0 malformed hashes or indices; 0 `removed` |
| 6 | Independent extraction (A: 1,000-block batches, 16 workers; B: 100-block batches, 4 workers) | PASS | Same 38,147,616 event ids; decoded tables identical; Parquet files byte-identical (SHA-256 `922fba96…87113`) |
| 7 | External dataset (wzsg) | PASS | Covers the week; same 37,909,477 exchange-V2 events, same per-contract and daily counts, same 13,825,753 transaction hashes, 0 events on one side only, 0 differences in 12 fields |
| 8a | One decoded event per raw log | PASS | Raw and decoded key sets equal, 38,147,616 each |
| 8b | Fields match the exchange-V2 ABI (independent decoder) | PASS | eth-abi decoded 200,000 seeded raw logs; all 16 compared fields equal, amounts compared as exact integers |
| 8c | Block timestamps and hashes | PASS | All 38,147,616 events: block hash and timestamp equal their header's |
| 8d | Deterministic decoding | PASS | Decoding the raw files again gives a frame equal to the stored Parquet (A and B) |
| 9 | Parquet integrity | PASS | Reads in full; schema as specified; 0 nulls; 0 duplicate keys; 38,147,616 rows = manifest total = raw rows; SHA-256 recorded |
| 10 | Reproducibility manifest | PASS | `run_manifest.json` |

## 1. Snapshot integrity

| Snapshot file | Bytes | Last-Modified | Download |
|---|---|---|---|
| `polygon-bor-base-0-75817088.tar.lz4` | 2,922,810,195,156 | 2025-09-03 05:20 UTC | 7,817 s, 14 chunk retries |
| `polygon-bor-part-75817089-96120696.tar.lz4` | 3,761,082,277,037 | 2026-10-25 10:43 UTC | 10,961 s, 16 chunk retries |

Both are "2.10.3-priv" builds (path-based state, pebble). The two trees merged without overlap: the
base holds only freezer files 0 to 767 (bodies), 0 to 22 (headers) and 0 to 781 (receipts), and the
part continues each numbering. The restored head is block 96,120,698.

A checksum would only show that our copy equals PublicNode's file. It would say nothing about whether
that file is the real chain. Checks 2a, 2b and 3 establish that without trusting the snapshot.

**Sync beyond the snapshot height:** PASS. Started online (job 3823945, Heimdall via the public REST
endpoint), Bor executed blocks from its state head 96,120,677 on, validating each one, and in about
4 minutes stored 28 blocks past the snapshot's header head of 96,120,698. All 28 hashes equal those
of `polygon.drpc.org` (`sync_beyond_snapshot.json`); the log has no bad block. Import ran at 0.2 to
0.4 blocks/s (7 to 11 Mgas/s), below the chain's 0.67 blocks/s (403,198 blocks in the week), so this node on GPFS can serve
history but cannot follow the chain head.

## 2. Canonical block verification

**Independent RPCs.** `canonical.py` drew 1,000 blocks with a fixed seed (20260713), the first and
last blocks included, and fetched each header from `polygon.drpc.org` and
`polygon.gateway.tenderly.co`; neither is PublicNode. Block hash and receiptsRoot matched our node in
all 2,000 comparisons.

**Ethereum checkpoints.** Polygon validators sign each range of blocks and submit it to the
RootChainProxy on Ethereum (`0x86E4Dc95…94C287`) as a checkpoint: a start block, an end block and the
Merkle root of `keccak(number, timestamp, transactionsRoot, receiptsRoot)` over the range. The 561
checkpoints #106,560 to #107,120 cover the week without gaps. They were read from `eth.drpc.org` and
`eth-mainnet.public.blastapi.io`, which agreed on every one. (`1rpc.io` was tried first and hit its
free-tier limit mid-run.) For every checkpoint, the root recomputed from our local headers equals the
root stored on Ethereum, both in an independent Python implementation and with Bor's own
`bor_getRootHash`.

What this proves: every header of the week, its receiptsRoot included, is the one Polygon's validator
set committed to Ethereum. A tampered or forked snapshot would fail this check.

## 3. Cryptographic receipt verification

For each sampled block, `chain.py` fetched all receipts with `eth_getBlockReceipts` and RLP-encoded
each in its consensus form: `rlp([status, cumulativeGasUsed, logsBloom, logs])`, behind its EIP-2718
type byte when it is a typed transaction. It then inserted them into a Merkle-Patricia trie keyed by
`rlp(index)` and compared the root with the header.

| Sample | Blocks | Receipts | Root matches | OrderFilled logs compared |
|---|---|---|---|---|
| 200 seeded random + 50 densest + first and last | 252 | 35,951 | 252 / 252 | 57,858, all equal to ours |

Transaction types seen were 0, 2, 4 (EIP-7702) and 0x7f (Polygon state-sync, included in the block
since the 2025 hard fork). The densest block has 990 events. The full chain of evidence runs: our
event → its receipt → the header's receiptsRoot (this check) → the checkpoint root on Ethereum
(check 2b).

## 4. Block-range coverage

`collector/fetch.py` writes `RAW/_manifest.jsonl`, one record per interval: first and last block,
status, event count, `eth_getLogs` calls, extraction time, RPC endpoint, output path, output SHA-256
and timings. A failed interval is recorded as `failed` with no file, never as an empty result, and the
run exits non-zero.

| | A | B |
|---|---|---|
| Batch / workers | 1,000 blocks / 16 | 100 blocks / 4 |
| Intervals | 404, all ok | 4,032, all ok |
| Blocks covered | 403,198 of 403,198 | 403,198 of 403,198 |
| Gaps / overlaps | 0 / 0 | 0 / 0 |
| Intervals split or retried | 0 | 0 |
| Fetch wall time | 228 s | 712 s |

`eth_getLogs` on Bor has no result-count limit (`rpc.logquerylimit` caps the number of addresses and
topics, not results), so a response cannot be silently cut short by the node. The logsBloom check
(4c) shows that no block lost all of an exchange's events. Losing only some of one exchange's events
in a block would pass the bloom; it is excluded by the receipts check (3, on its sample), the second
extraction (6) and the exact wzsg match (7). The collector also refuses a range past the node's head
or without receipts, where `eth_getLogs` may return an empty result instead of an error.

## 5. Event uniqueness

The event id is (transaction_hash, log_index), unique within chain 137. The raw-log checks found no
duplicates in either extraction, and every other count in check 5 of the summary is also 0.

## 6. Independent extraction

A and B differ in batch size (1,000 vs 100 blocks), number of workers and interval boundaries. They
returned the same 38,147,616 event ids, and their decoded Parquet files are byte-identical. Both read
the same database, so this tests the collector, not the chain data; the chain data is covered by 2
and 3.

## 7. External dataset comparison

wzsg/polymarket-orderfilled-v2 (Hugging Face, July partition; collector in
`github.com/wzsg/polymarket-analytics`, `pipelines/orderfilled/collector`) covers blocks 89,439,337 to
91,224,919 of the downloaded partition, so it contains the whole week. It uses the same event and the
same two exchange addresses, with a 512-block confirmation depth. It does not include the Protocol V2
proxy, so those 238,139 events are left out of the comparison. Its RPC source is set by an
environment variable and is not documented.

| Day (UTC) | Ours | wzsg |
|---|---|---|
| 2026-07-13 | 5,048,939 | 5,048,939 |
| 2026-07-14 | 5,843,860 | 5,843,860 |
| 2026-07-15 | 5,742,403 | 5,742,403 |
| 2026-07-16 | 5,364,946 | 5,364,946 |
| 2026-07-17 | 5,398,807 | 5,398,807 |
| 2026-07-18 | 5,290,557 | 5,290,557 |
| 2026-07-19 | 5,219,965 | 5,219,965 |
| **Total** | **37,909,477** | **37,909,477** |

By contract: CTF V2 31,622,327 and NegRisk V2 6,287,150 on both sides. Unique transactions: 13,825,753
on both sides. Exact id overlap: 37,909,477; missing from either side: 0. Field differences over
block_number, contract, order_hash, maker, taker, side, token_id, both amounts, fee, builder and
metadata: 0 (a null on one side counts as a difference). The receipt lookup for one-sided events had nothing to look up.

## 8. Raw data and decoding

Raw logs are stored exactly as the node returned them (hex strings, `RAW/*.parquet`), separately from
the decoded table. Decoding keeps amounts exact: the three amounts and the fee are stored as Int64
only after checking that their upper 196 bits are zero (a value that does not fit fails the run),
and tokenId is kept in full as a decimal string. The independent eth-abi decode of 200,000 logs
compared every field as an exact Python integer or string and found no difference.

## 9. Parquet integrity

| | Value |
|---|---|
| File | `extract_A/order_filled.parquet` (identical to B's), zstd |
| Rows | 38,147,616 = manifest total = raw rows |
| Bytes / SHA-256 | 2,225,102,423 / `922fba961fec28b54cff486f795cb9fd7f96e2264c9af2300fee8c84b2b87113` |
| Schema | 20 columns, types as specified in `validation/files.py` |
| Nulls / duplicate keys | 0 / 0 |

## 10. Reproducibility

`run_manifest.json` records:
- the chain id, Bor version (`bor/v2.10.3`, git `a16f123`) and Heimdall version (0.12.2);
- the snapshot files, sizes, dates and download records;
- the node configuration and its extra flags (`--maxpeers 0 --nodiscover --history.logs.disable`: offline, no log index);
- the interval and block boundaries, contracts and signature;
- SHA-256 of every code file;
- both extraction configurations;
- every check's status.

Code commits on branch `polygon-rpc-poc`:

| Step | Commit |
|---|---|
| Extractions A and B (`fetch.py`, `rpc.py`) | `184949a` |
| Decoding, file and chain checks | `79e5864` |
| Extraction and wzsg comparisons | `f4395fe` |
| Canonical checks and manifest | `8027c5a` |
| Sync check, manifest rerun (Heimdall version, `--node-job`), this report | `449a54a` |
| wzsg null-aware field comparison | `e161d6a` |
| Code-review fixes; all checks rerun (results in `validation/results/`) | `910c9aa` |

Later commits did not change how events are fetched or decoded: they changed validation code, the
RPC client's User-Agent, and the collector's guards against bad ranges and resumes. Every check was
rerun with `910c9aa`; decoding the raw files again with it reproduced the stored Parquet files
byte for byte (SHA-256 unchanged).

## Limitations

1. **Snapshot checksum.** NOT VERIFIED, for the reasons in 1a. Checks 2b and 3 cover authenticity,
   which is what matters for the research.
2. **Receipts.** Receipt-root reconstruction ran on 252 blocks, not all 403,198. The logsBloom
   check covers every block but cannot see a block that lost only some of one exchange's events;
   that case rests on the receipts sample, the two extractions and the exact wzsg match.
   Reconstructing every block is possible (about 400k `eth_getBlockReceipts` calls) if a complete
   check is wanted.
3. **Shared database.** Extractions A and B read the same database. Their agreement tests the
   collector; the authenticity of the data rests on checks 2 and 3 and the wzsg match.
4. **Snapshot provenance.** The node was restored from PublicNode, not synced from genesis; syncing
   from genesis is impractical on Yale's GPFS storage. Its own Heimdall had no peers (Polygon's
   sentries refused connections), so Bor was started against PublicNode's public Heimdall REST
   endpoint. That endpoint plays no part in reading stored history, and the checkpoints were read
   from Ethereum directly.
5. **wzsg's source.** wzsg does not document its upstream RPC, so it is an independent pipeline from
   an unknown source, not a guaranteed independent node.
6. **Protocol V2 proxy.** Its 238,139 events pass every local check but have no external comparison,
   because wzsg does not collect that contract.

## Overall assessment

The dataset is reliable enough for academic research. Coverage is complete and verified per block.
Every event is unique, well-formed and from an expected contract. Decoding is exact and
reproducible. The underlying chain data is the canonical Polygon mainnet chain, proved against
Polygon's checkpoints on Ethereum and two independent RPC providers. An independently built dataset
agrees on every event and field. No check failed.
