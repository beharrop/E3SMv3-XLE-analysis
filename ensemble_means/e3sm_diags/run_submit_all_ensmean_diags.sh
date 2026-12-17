#!/bin/bash
# ----------------------------------------------------------------------
# Submit the full set of E3SM Diags jobs for the E3SM-XLE ensemble means:
#
#   model_vs_obs   : historical, lowECS, highECS            (3 jobs)
#   model_vs_model : lowECS - Default, highECS - Default    (2 jobs)
#
# Usage (from the staged analysis_codes/<timestamp>/ dir or the repo):
#
#   bash run_submit_all_ensmean_diags.sh            # submit all 5 jobs
#   DRY_RUN=1 bash run_submit_all_ensmean_diags.sh  # print sbatch commands
#
# Optional overrides passed through to every job:
#   SETS="lat_lon lat_lon_vector"  SEASONS="ANN JJA"  NUM_WORKERS=32
# Optional Slurm overrides (default: values in run_ensmean_diags.slurm):
#   QOS=debug  TIME=00:30:00
#
# Quick test:
#   QOS=debug TIME=00:30:00 SETS=lat_lon SEASONS=ANN bash run_submit_all_ensmean_diags.sh
# ----------------------------------------------------------------------

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SLURM_SCRIPT="${SCRIPT_DIR}/run_ensmean_diags.slurm"
LOG_DIR="${SCRIPT_DIR}/logs"
mkdir -p "${LOG_DIR}"

EXTRA="RUNNER_DIR=${SCRIPT_DIR}"
[[ -n "${SETS:-}" ]]        && EXTRA+=",SETS=${SETS}"
[[ -n "${SEASONS:-}" ]]     && EXTRA+=",SEASONS=${SEASONS}"
[[ -n "${NUM_WORKERS:-}" ]] && EXTRA+=",NUM_WORKERS=${NUM_WORKERS}"

submit() {
  local name="$1" exports="$2"
  local cmd=(sbatch -J "${name}"
             -o "${LOG_DIR}/${name}.%j.out" -e "${LOG_DIR}/${name}.%j.err")
  [[ -n "${QOS:-}" ]]  && cmd+=(-q "${QOS}")
  [[ -n "${TIME:-}" ]] && cmd+=(-t "${TIME}")
  cmd+=(--export="ALL,${exports},${EXTRA}" "${SLURM_SCRIPT}")
  echo "${cmd[*]}"
  if [[ -z "${DRY_RUN:-}" ]]; then
    "${cmd[@]}"
  fi
}

for ens in historical lowECS highECS; do
  submit "diags_${ens}_obs" "ENS=${ens},RUN_TYPE=model_vs_obs"
done

for ens in lowECS highECS; do
  submit "diags_${ens}_vs_hist" "ENS=${ens},RUN_TYPE=model_vs_model,REF_ENS=historical"
done
