# Settings shared by the sample Slurm scripts, which source this file from the repo root.
# Edit it for your cluster, or put site-specific lines (module loads, PATH) in slurm/site.sh,
# which is git-ignored and sourced last. Python and its packages come from uv (run `uv sync`
# once); the node scripts also use curl, tar, ar (binutils) and coreutils.
export NODE=${NODE:-$HOME/polygon_node}  # node binaries, chain data (about 7 TB) and logs
export PATH=$HOME/.local/bin:$PATH       # where uv's standalone installer puts uv
export PY="uv run --no-sync python"   # the project's Python 3.12
export PYTHONUNBUFFERED=1                # progress lines reach the Slurm log as they happen
if [ -f slurm/site.sh ]; then source slurm/site.sh; fi
