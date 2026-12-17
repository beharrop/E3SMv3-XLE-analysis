#!/usr/bin/env python3

from e3sm_diags.parameter.core_parameter import CoreParameter
from e3sm_diags.run import runner


param = CoreParameter()

param.run_type = "model_vs_obs"

# Model/test climatology location.
param.test_data_path = (
    "/global/cfs/cdirs/e3smdata/simulations/v3.XLE/"
    "ensemble_averages/highECS/post/atm/180x360_aave/clim/30yr"
)

param.test_name = "v3.LR.highECS.historical_ensmean"
param.short_test_name = "v3.LR.highECS.historical_ensmean"

# Observational/reference data.
param.reference_data_path = (
    "/global/cfs/cdirs/e3sm/diagnostics/observations/Atm/climatology/MODISCOSP"
)
param.ref_name = "MODISCOSP"
param.short_ref_name = "MODIS-COSP"
param.ref_start_yr = 2002
param.ref_final_yr = 2016

# Output location.
param.results_dir = (
    "/global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages/v3.LR.highECS.historical_ensmean"
)

# Restrict to MODIS COSP annual histogram.
param.sets = ["cosp_histogram"]
param.seasons = ["ANN"]
param.variables = ["COSP_HISTOGRAM_MODIS"]

param.ref_name = "MODISCOSP"
param.short_ref_name = "MODIS-COSP"

# Optional but useful.
param.output_format = ["png", "pdf"]

param.multiprocessing = True
param.num_workers = 8

# Tell the runner what diagnostic set to run.
runner.sets_to_run = ["cosp_histogram"]

runner.run_diags([param])