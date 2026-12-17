#!/bin/bash
#SBATCH -J allECS_modis
#SBATCH -A e3sm
#SBATCH -C cpu
#SBATCH -q debug
#SBATCH -t 00:10:00
#SBATCH -N 1
#SBATCH -o allECS_modis.%j.out
#SBATCH -e allECS_modis.%j.err

source /global/common/software/e3sm/anaconda_envs/load_latest_e3sm_unified_pm-cpu.sh

python /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/diags_cfg/run_historicalECS_modis_cosp_only.py
#python /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/diags_cfg/run_lowECS_modis_cosp_only.py
#python /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/diags_cfg/run_highECS_modis_cosp_only.py