#!/bin/bash
#SBATCH -J allECS_modis
#SBATCH -A e3sm
#SBATCH -C cpu
#SBATCH -q debug
#SBATCH -t 00:10:00
#SBATCH -N 1
#SBATCH -o allECS_modis.%j.out
#SBATCH -e allECS_modis.%j.err

# Submit from the directory containing the run_*_modis_cosp_only.py scripts
# (e.g. the staged analysis_codes/<timestamp>/ directory).
RUNNER_DIR="${SLURM_SUBMIT_DIR:-$(pwd)}"

source /global/common/software/e3sm/anaconda_envs/load_latest_e3sm_unified_pm-cpu.sh

python "${RUNNER_DIR}/run_historical_modis_cosp_only.py"
#python "${RUNNER_DIR}/run_lowECS_modis_cosp_only.py"
#python "${RUNNER_DIR}/run_highECS_modis_cosp_only.py"
