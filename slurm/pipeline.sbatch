#!/bin/bash
#SBATCH -J pmskills
#SBATCH -c 32
#SBATCH --mem=400G
#SBATCH -t 12:00:00
#SBATCH -o %x_%j.log
#SBATCH --mail-type=FAIL
# The pipeline but the node downloads: download markets, process and classify, then a summary, then
# the checks of every layer (the job fails, and Slurm mails you, when a check fails), then the upload
# of the new classification files to Hugging Face (log in with `hf auth login` or export HF_TOKEN).
# Run the node downloads first (slurm/node_downloads.sh). Submit from the repo root, with options
# of pmskills before the command (such as --data-dir DIR):
#   sbatch slurm/pipeline.sbatch [--data-dir DIR]
# A monthly update took 40 minutes; a full rebuild of the trade table wants more cores (-c 64).
set -euo pipefail
source slurm/env.sh
time uv run --no-sync pmskills "$@" run
time uv run --no-sync pmskills "$@" validate
# publish uploads to the maintainers' dataset, which needs their token: for a run of your own,
# add `--repo YOU/DATASET` after `publish`, or delete the line.
time uv run --no-sync pmskills "$@" publish
