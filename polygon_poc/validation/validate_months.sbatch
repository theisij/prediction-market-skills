#!/bin/bash
# validate_months.sh in its own job: decoding and checking a month peaks at ~150 GB, which must not
# share the node job's memory. No RPC needed.
#   sbatch validate_months.sbatch RAW_DIR OUT_DIR [MONTH ...]
#SBATCH -J v2check
#SBATCH -p gpunormal
#SBATCH -c 32
#SBATCH --mem=240G
#SBATCH -t 0-06:00:00
#SBATCH -o /gpfs/home/ffr7/pmskills_jobs/polygon_poc/v2check_%j.log
bash "$HOME/prediction-market-skills/polygon_poc/validation/validate_months.sh" "$@"
