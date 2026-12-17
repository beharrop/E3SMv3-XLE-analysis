#!/bin/bash
#SBATCH -J ensmean_diags
#SBATCH -A e3sm
#SBATCH -C cpu
#SBATCH -q regular
#SBATCH -t 02:00:00
#SBATCH -N 1
#SBATCH -o ensmean_diags.%x.%j.out
#SBATCH -e ensmean_diags.%x.%j.err

# ----------------------------------------------------------------------
# One E3SM Diags job on an E3SM-XLE ensemble mean.
#
# Configured through environment variables (normally set by
# run_submit_all_ensmean_diags.sh via `sbatch --export=ALL,...`):
#
#   ENS          historical | lowECS | highECS          (required)
#   RUN_TYPE     model_vs_obs | model_vs_model          (default model_vs_obs)
#   REF_ENS      reference ensemble for model_vs_model  (default historical)
#   SETS         space-separated set list               (default: all climo sets)
#   SEASONS      space-separated season list            (default: ANN DJF MAM JJA SON)
#   NUM_WORKERS  E3SM Diags worker count                (default 32)
#   RUNNER_DIR   directory containing run_ensmean_diags.py
#                (default: $SLURM_SUBMIT_DIR)
#
# Manual example:
#   sbatch --export=ALL,ENS=lowECS,RUN_TYPE=model_vs_obs run_ensmean_diags.slurm
# ----------------------------------------------------------------------

set -euo pipefail

: "${ENS:?ENS must be set (historical|lowECS|highECS)}"
RUN_TYPE="${RUN_TYPE:-model_vs_obs}"
REF_ENS="${REF_ENS:-historical}"
NUM_WORKERS="${NUM_WORKERS:-32}"
RUNNER_DIR="${RUNNER_DIR:-${SLURM_SUBMIT_DIR:-$(pwd)}}"

WWW_ROOT="/global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages"

# The e3sm-unified activate/deactivate hooks reference unset variables, so
# disable nounset while sourcing (otherwise `set -u` kills the job here).
set +u
source /global/common/software/e3sm/anaconda_envs/load_latest_e3sm_unified_pm-cpu.sh
set -u

ARGS=(--ens "${ENS}" --run-type "${RUN_TYPE}" --num-workers "${NUM_WORKERS}")
if [[ "${RUN_TYPE}" == "model_vs_model" ]]; then
  ARGS+=(--ref-ens "${REF_ENS}")
fi
if [[ -n "${SETS:-}" ]]; then
  # shellcheck disable=SC2206
  ARGS+=(--sets ${SETS})
fi
if [[ -n "${SEASONS:-}" ]]; then
  # shellcheck disable=SC2206
  ARGS+=(--seasons ${SEASONS})
fi

echo "Host:       $(hostname)"
echo "Start:      $(date)"
echo "Runner dir: ${RUNNER_DIR}"
echo "Command:    python ${RUNNER_DIR}/run_ensmean_diags.py ${ARGS[*]}"
echo

# Don't let a non-zero exit from E3SM Diags (e.g. one failed variable)
# skip the permission fix below.
set +e
python "${RUNNER_DIR}/run_ensmean_diags.py" "${ARGS[@]}"
STATUS=$?
set -e

chmod -R a+rX "${WWW_ROOT}" 2>/dev/null || true

echo
echo "End:        $(date)"
echo "Exit code:  ${STATUS}"
exit "${STATUS}"
