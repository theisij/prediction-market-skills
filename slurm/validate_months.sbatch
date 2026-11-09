#!/bin/bash
# validate_months.sh in its own job: decoding and checking a month peaks at ~150 GB, which must not
# share the node job's memory. No RPC needed.
# Set WZSG to the folder of the Hugging Face dataset wzsg/polymarket-orderfilled-v2. From the repo root:
#   WZSG=<folder> sbatch --export=ALL slurm/validate_months.sbatch RAW_DIR OUT_DIR [MONTH ...]
#SBATCH -J v2check
#SBATCH -c 32
#SBATCH --mem=240G
#SBATCH -t 0-06:00:00
#SBATCH -o %x_%j.log
source slurm/env.sh
bash polygon_node/validation/validate_months.sh "$@"
