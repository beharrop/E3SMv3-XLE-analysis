#!/bin/bash

set -euo pipefail

# ----------------------------------------------------------------------
# Stage E3SM-XLE ensemble-mean E3SM Diags analysis scripts.
#
# This script copies the git-tracked E3SM Diags runner scripts from:
#
#   <repo>/ensemble_means/e3sm_diags/
#
# to a timestamped shared CFS directory:
#
#   /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/analysis_codes/YYYYMMDD_HHMMSS/
#
# The staged directory is intended to be a runnable snapshot that
# colleagues can use without knowing where an individual's personal repo
# clone lives.
# ----------------------------------------------------------------------

# Directory containing this staging script:
#   <repo>/ensemble_means/e3sm_diags
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Repo root, assuming this script lives in:
#   <repo>/ensemble_means/e3sm_diags/stage_analysis_codes.sh
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# Shared destination base.
DEST_BASE="/global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/analysis_codes"

# Timestamped destination directory.
TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
DEST_DIR="${DEST_BASE}/${TIMESTAMP}"

mkdir -p "${DEST_DIR}"

echo "============================================================"
echo "Staging E3SM-XLE ensemble-mean E3SM Diags analysis codes"
echo "============================================================"
echo
echo "Source script directory:"
echo "  ${SCRIPT_DIR}"
echo
echo "Repo root:"
echo "  ${REPO_ROOT}"
echo
echo "Destination:"
echo "  ${DEST_DIR}"
echo

# ----------------------------------------------------------------------
# Copy runnable analysis scripts.
# ----------------------------------------------------------------------

# Copy Python E3SM Diags runner scripts.
if compgen -G "${SCRIPT_DIR}/run_*.py" > /dev/null; then
  echo "Copying Python runner scripts:"
  for f in "${SCRIPT_DIR}"/run_*.py; do
    echo "  $(basename "${f}")"
    cp "${f}" "${DEST_DIR}/"
  done
else
  echo "WARNING: No run_*.py files found in ${SCRIPT_DIR}"
fi

# Copy shell run/submit helper scripts, but do not copy this staging script.
if compgen -G "${SCRIPT_DIR}/run_*.sh" > /dev/null; then
  echo
  echo "Copying shell run scripts:"
  for f in "${SCRIPT_DIR}"/run_*.sh; do
    echo "  $(basename "${f}")"
    cp "${f}" "${DEST_DIR}/"
  done
fi

# Copy SLURM scripts if present.
if compgen -G "${SCRIPT_DIR}/*.slurm" > /dev/null; then
  echo
  echo "Copying SLURM scripts:"
  for f in "${SCRIPT_DIR}"/*.slurm; do
    echo "  $(basename "${f}")"
    cp "${f}" "${DEST_DIR}/"
  done
fi

# Copy small text/markdown documentation if present.
if compgen -G "${SCRIPT_DIR}/*.md" > /dev/null; then
  echo
  echo "Copying markdown documentation:"
  for f in "${SCRIPT_DIR}"/*.md; do
    echo "  $(basename "${f}")"
    cp "${f}" "${DEST_DIR}/"
  done
fi

if compgen -G "${SCRIPT_DIR}/*.txt" > /dev/null; then
  echo
  echo "Copying text documentation:"
  for f in "${SCRIPT_DIR}"/*.txt; do
    echo "  $(basename "${f}")"
    cp "${f}" "${DEST_DIR}/"
  done
fi

# ----------------------------------------------------------------------
# Write provenance.
# ----------------------------------------------------------------------

GIT_COMMIT="$(git -C "${REPO_ROOT}" rev-parse HEAD 2>/dev/null || echo "unknown")"
GIT_BRANCH="$(git -C "${REPO_ROOT}" branch --show-current 2>/dev/null || echo "unknown")"

{
  echo "E3SM-XLE ensemble-mean E3SM Diags staged analysis codes"
  echo "======================================================="
  echo
  echo "Timestamp:"
  echo "  ${TIMESTAMP}"
  echo
  echo "Date:"
  echo "  $(date)"
  echo
  echo "User:"
  echo "  ${USER:-unknown}"
  echo
  echo "Host:"
  echo "  $(hostname)"
  echo
  echo "Source script directory:"
  echo "  ${SCRIPT_DIR}"
  echo
  echo "Repo root:"
  echo "  ${REPO_ROOT}"
  echo
  echo "Destination:"
  echo "  ${DEST_DIR}"
  echo
  echo "Git branch:"
  echo "  ${GIT_BRANCH}"
  echo
  echo "Git commit:"
  echo "  ${GIT_COMMIT}"
  echo
  echo "Git status:"
  git -C "${REPO_ROOT}" status --short 2>/dev/null || true
  echo
  echo "Staged files:"
  find "${DEST_DIR}" -maxdepth 1 -type f -printf "  %f\n" | sort
} > "${DEST_DIR}/provenance.txt"

# ----------------------------------------------------------------------
# Write README for collaborators.
# ----------------------------------------------------------------------

cat > "${DEST_DIR}/README_run.txt" <<EOF
E3SM-XLE ensemble-mean E3SM Diags staged analysis scripts
=========================================================

This directory contains a staged copy of E3SM Diags runner scripts from:

  ${SCRIPT_DIR}

Source repo:

  ${REPO_ROOT}

Git branch:

  ${GIT_BRANCH}

Git commit:

  ${GIT_COMMIT}

Staged directory:

  ${DEST_DIR}

Typical interactive usage
-------------------------

  cd ${DEST_DIR}
  source /global/common/software/e3sm/anaconda_envs/load_latest_e3sm_unified_pm-cpu.sh

Full ensemble-mean diagnostics (recommended)
-------------------------------------------

Submit all jobs (3x model_vs_obs + lowECS/highECS vs Default):

  bash run_submit_all_ensmean_diags.sh
  DRY_RUN=1 bash run_submit_all_ensmean_diags.sh   # preview only

Restrict sets/seasons for every job, e.g. a quick test:

  SETS="lat_lon" SEASONS="ANN" bash run_submit_all_ensmean_diags.sh

Single job:

  sbatch --export=ALL,ENS=lowECS,RUN_TYPE=model_vs_obs run_ensmean_diags.slurm

Interactive / check configuration:

  python run_ensmean_diags.py --ens lowECS --run-type model_vs_model --dry-run
  python run_ensmean_diags.py --help

Logs go to ./logs/.

MODIS COSP histogram only (original scripts)
--------------------------------------------

  python run_highECS_modis_cosp_only.py
  python run_lowECS_modis_cosp_only.py
  python run_historical_modis_cosp_only.py

or:

  sbatch run_allECS_modis_cosp_only.sh

Expected input data locations
-----------------------------

The ensemble-mean climatology files are expected under:

  /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/historical/post/atm/180x360_aave/clim/30yr/
  /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/lowECS/post/atm/180x360_aave/clim/30yr/
  /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/highECS/post/atm/180x360_aave/clim/30yr/

Expected output web root
------------------------

Results are expected under:

  /global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages/<case>/model_vs_obs/
  /global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages/<case>/model_vs_v3.LR.historical_ensmean/

Browser URL:

  https://portal.nersc.gov/cfs/e3sm/v3.XLE/ensemble_averages/

After results are generated, make web output readable with:

  chmod -R a+rX /global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages/

Notes
-----

The Python runner scripts should use absolute paths for input data,
observational data, and results directories so that they run correctly
from this staged location.
EOF

# ----------------------------------------------------------------------
# Permissions.
# ----------------------------------------------------------------------

# Make staged codes readable/executable by collaborators.
chmod -R a+rX "${DEST_DIR}"

# Ensure shell scripts in staged dir are executable where applicable.
if compgen -G "${DEST_DIR}/*.sh" > /dev/null; then
  chmod a+rx "${DEST_DIR}"/*.sh
fi

if compgen -G "${DEST_DIR}/*.slurm" > /dev/null; then
  chmod a+r "${DEST_DIR}"/*.slurm
fi

# ----------------------------------------------------------------------
# Summary.
# ----------------------------------------------------------------------

echo
echo "============================================================"
echo "Staging complete"
echo "============================================================"
echo
echo "Staged analysis codes to:"
echo "  ${DEST_DIR}"
echo
echo "Contents:"
ls -lh "${DEST_DIR}"
echo
echo "Provenance:"
echo "  ${DEST_DIR}/provenance.txt"
echo
echo "README:"
echo "  ${DEST_DIR}/README_run.txt"
echo
echo "Example usage:"
echo "  cd ${DEST_DIR}"
echo "  source /global/common/software/e3sm/anaconda_envs/load_latest_e3sm_unified_pm-cpu.sh"
echo "  DRY_RUN=1 bash run_submit_all_ensmean_diags.sh"
echo "  bash run_submit_all_ensmean_diags.sh"
echo