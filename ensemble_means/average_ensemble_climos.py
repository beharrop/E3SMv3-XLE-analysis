#!/usr/bin/env python3

"""
Average 30-year atmosphere climatology NetCDF files across ensemble members.

The three ensembles are:

  1. /global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.historical_*/
  2. /global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.lowECS.historical_*/
  3. /global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.highECS.historical_*/

Input files per member are expected under:

  <member>/post/atm/180x360_aave/clim/30yr/*_climo.nc

Output files are written under:

  /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/<ensemble_label>/post/atm/180x360_aave/clim/30yr/

Example input files:

  /global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.historical_0001/post/atm/180x360_aave/clim/30yr/v3.LR.historical_0001_ANN_198501_201412_climo.nc
  /global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.historical_0002/post/atm/180x360_aave/clim/30yr/v3.LR.historical_0002_ANN_198501_201412_climo.nc

Example output file:

  /global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages/historical/post/atm/180x360_aave/clim/30yr/v3.LR.historical_ensmean_ANN_198501_201412_climo.nc
"""

from pathlib import Path
from collections import defaultdict
import glob
import xarray as xr


# ---------------------------------------------------------------------
# User settings
# ---------------------------------------------------------------------

BASE_OUT = Path(
    "/global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages"
)

GRID_SUBDIR = Path("post/atm/180x360_aave/clim/30yr")

EXPECTED_NMEMBERS = 25

# If True, overwrite existing ensemble-mean files.
OVERWRITE = False

ENSEMBLES = [
    {
        "label": "historical",
        "member_glob": "/global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.historical_*",
        "out_case": "v3.LR.historical_ensmean",
    },
    {
        "label": "lowECS",
        "member_glob": "/global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.lowECS.historical_*",
        "out_case": "v3.LR.lowECS.historical_ensmean",
    },
    {
        "label": "highECS",
        "member_glob": "/global/cfs/cdirs/e3smdata/simulations/v3.XLE/v3.LR.highECS.historical_*",
        "out_case": "v3.LR.highECS.historical_ensmean",
    },
]


# ---------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------

def find_member_dirs(member_glob):
    """
    Find ensemble member directories.
    """
    member_dirs = sorted(Path(p) for p in glob.glob(member_glob))
    member_dirs = [p for p in member_dirs if p.is_dir()]
    return member_dirs


def get_suffix_from_member_file(member_dir: Path, nc_file: Path) -> str:
    """
    Strip the member case prefix from the climatology filename.

    Example:

      member_dir.name:
        v3.LR.historical_0001

      nc_file.name:
        v3.LR.historical_0001_ANN_198501_201412_climo.nc

      returned suffix:
        ANN_198501_201412_climo.nc

    The output file will then be:

      v3.LR.historical_ensmean_ANN_198501_201412_climo.nc
    """
    case_name = member_dir.name
    fname = nc_file.name

    prefix = case_name + "_"

    if fname.startswith(prefix):
        return fname[len(prefix):]

    # Fallback: if the filename does not start with the member case name,
    # group by full filename. This avoids accidental incorrect stripping.
    return fname


def collect_files_for_ensemble(member_dirs):
    """
    Collect climatology files across all member directories.

    Returns
    -------
    grouped : dict
        Dictionary of:

          suffix -> list of (member_name, file_path)

        where suffix is something like:

          ANN_198501_201412_climo.nc
          DJF_198501_201412_climo.nc
          MAM_198501_201412_climo.nc
          JJA_198501_201412_climo.nc
          SON_198501_201412_climo.nc
    """
    grouped = defaultdict(list)

    for member_dir in member_dirs:
        climo_dir = member_dir / GRID_SUBDIR

        if not climo_dir.is_dir():
            print(f"WARNING: missing climatology directory: {climo_dir}")
            continue

        files = sorted(climo_dir.glob("*_climo.nc"))

        if not files:
            print(f"WARNING: no *_climo.nc files found in: {climo_dir}")
            continue

        for f in files:
            suffix = get_suffix_from_member_file(member_dir, f)
            grouped[suffix].append((member_dir.name, f))

    return grouped

def write_zppy_climo_status(out_case: str):
    """
    Write a dummy zppy climo status file so zppy/e3sm_diags will not skip
    because it thinks the climo step has not completed.
    """

    status_dir = (
        Path("/global/cfs/cdirs/e3smdata/simulations/v3.XLE/ensemble_averages")
        / "e3sm_diags"
        / out_case
        / "post"
        / "scripts"
    )

    status_dir.mkdir(parents=True, exist_ok=True)

    status_file = status_dir / "climo_180x360_aave_1985-2014.status"

    with open(status_file, "w") as f:
        f.write("OK\n")

    print()
    print("Wrote zppy climo status file:")
    print(f"  {status_file}")

def make_encoding(ds: xr.Dataset):
    """
    Build NetCDF encoding.

    Light compression is used for floating-point variables.
    """
    encoding = {}

    for name, da in ds.data_vars.items():
        if da.dtype.kind == "f":
            encoding[name] = {
                "zlib": True,
                "complevel": 1,
            }

    return encoding


def average_group(member_file_pairs, out_path: Path):
    """
    Average one group of matching climatology files across ensemble members.
    """
    member_names = [member_name for member_name, _ in member_file_pairs]
    files = [str(path) for _, path in member_file_pairs]

    ds = xr.open_mfdataset(
        files,
        combine="nested",
        concat_dim="member",
        decode_times=False,
        data_vars="all",
        coords="minimal",
        compat="override",
        join="override",
        parallel=True,
        chunks={},
    )

    ds = ds.assign_coords(member=("member", member_names))

    mean_ds = ds.mean(
        dim="member",
        skipna=True,
        keep_attrs=True,
    )

    mean_ds.attrs = dict(ds.attrs)
    mean_ds.attrs["ensemble_mean_nmembers"] = len(files)
    mean_ds.attrs["ensemble_mean_members"] = ", ".join(member_names)
    mean_ds.attrs["ensemble_mean_input_files"] = "\n".join(files)
    mean_ds.attrs["ensemble_mean_note"] = (
        "Created by averaging member 30-year climatology files along a synthetic member dimension."
    )

    encoding = make_encoding(mean_ds)

    out_path.parent.mkdir(parents=True, exist_ok=True)

    mean_ds.to_netcdf(out_path, encoding=encoding)

    ds.close()
    mean_ds.close()


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():
    for ens in ENSEMBLES:
        label = ens["label"]
        member_glob = ens["member_glob"]
        out_case = ens["out_case"]

        print()
        print("=" * 80)
        print(f"Processing ensemble: {label}")
        print(f"Member glob: {member_glob}")

        member_dirs = find_member_dirs(member_glob)

        print(f"Found {len(member_dirs)} member directories.")

        if len(member_dirs) != EXPECTED_NMEMBERS:
            print(
                f"WARNING: expected {EXPECTED_NMEMBERS} members, "
                f"but found {len(member_dirs)}."
            )

        for member_dir in member_dirs:
            print(f"  {member_dir}")

        grouped = collect_files_for_ensemble(member_dirs)

        print(f"Found {len(grouped)} distinct climatology file groups.")

        out_dir = BASE_OUT / label / GRID_SUBDIR
        out_dir.mkdir(parents=True, exist_ok=True)

        for suffix, member_file_pairs in sorted(grouped.items()):
            nmembers = len(member_file_pairs)

            if nmembers != EXPECTED_NMEMBERS:
                print()
                print(
                    f"WARNING: file group has {nmembers} members, "
                    f"expected {EXPECTED_NMEMBERS}."
                )
                print(f"Group suffix: {suffix}")

            out_file = out_dir / f"{out_case}_{suffix}"

            print()
            print(f"Averaging group: {suffix}")
            print(f"Number of files: {nmembers}")
            print(f"Output: {out_file}")

            if out_file.exists() and not OVERWRITE:
                print("Output exists and OVERWRITE=False. Skipping.")
                continue

            for member_name, file_path in member_file_pairs:
                print(f"  {member_name}: {file_path}")

            average_group(member_file_pairs, out_file)

            print("Done.")

        write_zppy_climo_status(out_case)
if __name__ == "__main__":
    main()