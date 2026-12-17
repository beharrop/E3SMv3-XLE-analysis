#!/usr/bin/env python3
"""
Run E3SM Diags on the E3SM-XLE ensemble-mean climatologies.

The ensemble-mean climo files are produced by
``ensemble_means/average_ensemble_climos.py`` and live under::

    /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/<ens>/post/atm/180x360_aave/clim/30yr/

Two kinds of runs are supported:

  model_vs_obs
      One ensemble mean vs. the standard E3SM Diags observational
      climatologies. The obs dataset for each variable is chosen by the
      E3SM Diags default cfgs, so no global ``ref_name`` is set.

  model_vs_model
      One ensemble mean vs. another ensemble mean (default reference is the
      Default/"historical" ensemble mean), e.g. lowECS - Default.

Results are written to::

    /global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages/<test_case>/model_vs_obs/
    /global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages/<test_case>/model_vs_<ref_case>/

Examples
--------
    # All default climo sets, lowECS vs obs
    python run_ensmean_diags.py --ens lowECS --run-type model_vs_obs

    # highECS minus Default, lat_lon only, ANN + JJA
    python run_ensmean_diags.py --ens highECS --run-type model_vs_model \\
        --sets lat_lon --seasons ANN JJA

    # Print the resolved configuration without running E3SM Diags
    python run_ensmean_diags.py --ens historical --dry-run
"""

import argparse
import glob
import os
import sys

# ── Configuration ────────────────────────────────────────────────────────────

ENSMEAN_ROOT = "/global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages"
CLIMO_SUBDIR = "post/atm/180x360_aave/clim/30yr"

OBS_CLIMO_PATH = "/global/cfs/cdirs/e3sm/diagnostics/observations/Atm/climatology/"

WWW_ROOT = "/global/cfs/cdirs/e3sm/www/v3.XLE/ensemble_averages"

# label -> case name used in the ensemble-mean climo filenames
ENSEMBLES = {
    "historical": "v3.LR.historical_ensmean",
    "lowECS": "v3.LR.lowECS.historical_ensmean",
    "highECS": "v3.LR.highECS.historical_ensmean",
}

SHORT_NAMES = {
    "historical": "Default ensmean",
    "lowECS": "lowECS ensmean",
    "highECS": "highECS ensmean",
}

# Climatology-based sets appropriate for ensemble means. Time-series-based
# sets (enso_diags, qbo, area_mean_time_series, diurnal_cycle, tc_analysis)
# are intentionally excluded: ensemble averaging destroys the internal
# variability those sets are meant to diagnose.
# Sets are checked against the installed E3SM Diags default cfgs at run time
# (see filter_installed_sets); unsupported ones are skipped with a warning.
DEFAULT_SETS = [
    "lat_lon",
    "zonal_mean_xy",
    "zonal_mean_2d",
    "zonal_mean_2d_stratosphere",
    "polar",
    "meridional_mean_2d",
    "cosp_histogram",
    "annual_cycle_zonal_mean",
]

# Sets that need monthly (01..12) climo files rather than seasonal ones.
MONTHLY_CLIMO_SETS = {"annual_cycle_zonal_mean"}

DEFAULT_SEASONS = ["ANN", "DJF", "MAM", "JJA", "SON"]


# ── Helpers ──────────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run E3SM Diags on E3SM-XLE ensemble-mean climatologies."
    )
    parser.add_argument(
        "--ens", required=True, choices=sorted(ENSEMBLES),
        help="Test ensemble.",
    )
    parser.add_argument(
        "--run-type", default="model_vs_obs",
        choices=["model_vs_obs", "model_vs_model"],
    )
    parser.add_argument(
        "--ref-ens", default="historical", choices=sorted(ENSEMBLES),
        help="Reference ensemble for model_vs_model (default: historical).",
    )
    parser.add_argument(
        "--sets", nargs="+", default=DEFAULT_SETS,
        help="E3SM Diags sets to run (default: all climatology sets).",
    )
    parser.add_argument(
        "--seasons", nargs="+", default=DEFAULT_SEASONS,
    )
    parser.add_argument(
        "--num-workers", type=int, default=32,
    )
    parser.add_argument(
        "--pdf", action="store_true",
        help="Also write PDF figures (slower, more disk).",
    )
    parser.add_argument(
        "--results-dir", default=None,
        help="Override output directory.",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print the resolved configuration and exit.",
    )
    # parse_known_args + resetting sys.argv below keeps E3SM Diags' own
    # argparse-based parser from choking on our custom flags.
    args, _unknown = parser.parse_known_args()
    return args


def climo_dir(label: str) -> str:
    return os.path.join(ENSMEAN_ROOT, label, CLIMO_SUBDIR)


def has_climo(path: str, case: str, season: str) -> bool:
    return bool(glob.glob(os.path.join(path, f"{case}_{season}_*climo.nc")))


def check_inputs(path: str, case: str, seasons, sets, strict: bool = True):
    """Verify seasonal climo files exist; drop monthly-climo sets if needed.

    With ``strict=False`` (used by --dry-run) problems are reported as
    warnings instead of aborting.
    """
    def fail(msg):
        if strict:
            sys.exit(f"ERROR: {msg}")
        print(f"WARNING: {msg}")

    if not os.path.isdir(path):
        fail(f"climo directory not found: {path}")
        return list(sets)

    missing = [s for s in seasons if not has_climo(path, case, s)]
    if missing:
        fail(f"missing {case} climo files for seasons {missing} in {path}")

    months = [f"{m:02d}" for m in range(1, 13)]
    have_monthly = all(has_climo(path, case, m) for m in months)
    kept = []
    for s in sets:
        if s in MONTHLY_CLIMO_SETS and not have_monthly:
            print(
                f"WARNING: skipping '{s}': monthly 01-12 climo files for "
                f"{case} not found in {path}"
            )
            continue
        kept.append(s)
    return kept


def filter_installed_sets(sets, run_type):
    """
    Drop sets whose default cfg (<set>_<run_type>.cfg) is not installed in
    this E3SM Diags version, instead of letting run_diags abort.
    """
    try:
        from e3sm_diags.e3sm_diags_driver import get_default_diags_path
    except ImportError:
        return list(sets)
    kept = []
    for s in sets:
        try:
            get_default_diags_path(s, run_type, False)
            kept.append(s)
        except Exception as exc:
            print(f"WARNING: skipping set '{s}' for {run_type}: {exc}")
    return kept


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    args = parse_args()
    # See note in parse_args().
    sys.argv = sys.argv[:1]

    test_case = ENSEMBLES[args.ens]
    test_path = climo_dir(args.ens)
    strict = not args.dry_run
    sets = check_inputs(test_path, test_case, args.seasons, args.sets, strict)

    if args.run_type == "model_vs_model":
        if args.ref_ens == args.ens:
            sys.exit("ERROR: --ref-ens must differ from --ens.")
        ref_case = ENSEMBLES[args.ref_ens]
        ref_path = climo_dir(args.ref_ens)
        sets = check_inputs(ref_path, ref_case, args.seasons, sets, strict)
        subdir = f"model_vs_{ref_case}"
    else:
        ref_case = None
        ref_path = OBS_CLIMO_PATH
        subdir = "model_vs_obs"

    if not sets:
        sys.exit("ERROR: no sets left to run.")

    results_dir = args.results_dir or os.path.join(WWW_ROOT, test_case, subdir)

    print("=" * 72)
    print("E3SM Diags on ensemble means")
    print(f"  run_type     : {args.run_type}")
    print(f"  test         : {test_case}")
    print(f"  test path    : {test_path}")
    print(f"  ref          : {ref_case or '(obs, per-variable defaults)'}")
    print(f"  ref path     : {ref_path}")
    print(f"  sets         : {sets}")
    print(f"  seasons      : {args.seasons}")
    print(f"  results_dir  : {results_dir}")
    print(f"  num_workers  : {args.num_workers}")
    print("=" * 72, flush=True)

    if args.dry_run:
        return

    # Import here so --dry-run / --help work without e3sm_diags installed.
    from e3sm_diags.parameter.core_parameter import CoreParameter
    from e3sm_diags.run import runner

    sets = filter_installed_sets(sets, args.run_type)
    if not sets:
        sys.exit("ERROR: none of the requested sets are supported by this E3SM Diags.")
    print(f"Running sets: {sets}", flush=True)

    param = CoreParameter()
    param.run_type = args.run_type

    param.test_data_path = test_path
    param.test_name = test_case
    param.short_test_name = SHORT_NAMES[args.ens]

    param.reference_data_path = ref_path
    if ref_case is not None:
        param.ref_name = ref_case
        param.short_ref_name = SHORT_NAMES[args.ref_ens]

    param.seasons = args.seasons
    param.results_dir = results_dir
    param.output_format = ["png", "pdf"] if args.pdf else ["png"]

    param.multiprocessing = True
    param.num_workers = args.num_workers

    runner.sets_to_run = sets
    runner.run_diags([param])


if __name__ == "__main__":
    main()
