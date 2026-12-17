#!/usr/bin/env python3
"""
Circulation maps comparing the three E3SM v3.XLE large ensembles
(Default, Low-ECS, High-ECS) against each other and ERA5.

Fields
------
  sfc_wind  : shading = U10 (mean 10 m wind speed)
              vectors = lowest-model-level wind (U, V at the bottom level,
                        equivalent to UBOT/VBOT)
              bias row vs ERA5 uses the speed of the mean vector wind for
              both model (lowest level) and ERA5 (uas/vas, 10 m), since
              ERA5 has no mean-speed field
  sfc_stress: shading = |tau| (magnitude of the climatological stress vector)
              vectors = (TAUX, TAUY), oriented as stress ON the surface
                        (positive in the direction of the wind, ERA5/CMIP
                        convention). E3SM writes TAUX/TAUY with the opposite
                        sign; the sign is checked and flipped automatically
                        (see orient_stress()).
  wind850,  : shading = speed of the climatological vector wind on the
  wind200     pressure level; vectors = (u, v). Interpolated in log-pressure
              from hybrid levels per member; NaN where the level is below
              ground (e.g. 850 hPa over Tibet/Antarctica). 200 hPa shows the
              subtropical/upper-level jets.
  omega500  : 500 hPa vertical pressure velocity, hPa/day (negative = ascent),
              interpolated in log-pressure from hybrid levels using
              hyam/hybm/P0/PS, per member.

Inputs
------
Per-member zppy climatologies (1985-2014, 180x360_aave):

  <XLE>/<case>_<mem>/post/atm/180x360_aave/clim/30yr/<case>_<mem>_<SEASON>_*_climo.nc

Every member is processed individually, so ensemble means are means of
per-member derived fields (important for omega500, which is nonlinear in PS)
and member spread is available for significance testing.

ERA5 climatology from the E3SM Diags observation directory (variable names are
auto-detected; ERA5 panels are left blank if not found).

Outputs (default plots/circulation/)
------------------------------------
  {field}_{SEASON}_ensmean_maps_1985_2014.png
      field = sfc_wind, sfc_stress, wind850, wind200, omega500
  zonalmean_circulation_{SEASON}_1985_2014.png

Map layout:

  Default            | Low-ECS            | High-ECS            (ensemble means)
  Default - ERA5     | Low-ECS - ERA5     | High-ECS - ERA5     (bias)
           Low-ECS - Default   | High-ECS - Default             (stippled where significant)

Each row has its own colorbar. If ERA5 lacks a field, the bias row is omitted.

Significance: two-sided Welch t-test across members at each grid point
(default p < 0.05; --stipple-method fdr applies the Wilks (2016) false
discovery rate control instead).

Usage
-----
  # On a compute node (reads ~75 files per season):
  salloc -q interactive -C cpu -N 1 -t 01:00:00
  source /global/common/software/e3sm/anaconda_envs/load_latest_e3sm_unified_pm-cpu.sh
  python spatial_map_circulation.py

  # Quick test: 3 members per ensemble, ANN only
  python spatial_map_circulation.py --seasons ANN --max-members 3

Derived per-member fields are cached (default $SCRATCH/xle_circulation_cache)
so re-plotting is fast. Use --refresh-cache to rebuild.
"""

import argparse
import glob
import os
import re
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import xarray as xr
from scipy import stats

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import matplotlib.colors as mcolors

import cartopy.crs as ccrs
from cartopy.util import add_cyclic_point


# ── Configuration ─────────────────────────────────────────────────────────────

XLE_PARENT_DIR = Path("/global/cfs/cdirs/e3smdata/simulations/v3.XLE")
CLIMO_SUBDIR = Path("post/atm/180x360_aave/clim/30yr")

OBS_DIR = Path(
    "/global/cfs/cdirs/e3sm/diagnostics/observations/Atm/climatology/ERA5"
)

# Ensemble key -> case prefix. Order here sets plotting order.
ENSEMBLES = {
    "default": "v3.LR.historical",
    "lowECS": "v3.LR.lowECS.historical",
    "highECS": "v3.LR.highECS.historical",
}

DISPLAY_NAMES = {
    "default": "Default",
    "lowECS": "Low-ECS",
    "highECS": "High-ECS",
}

# Same colors as E3SM_diags_RMSE_comparison.ipynb
ENS_COLORS = {
    "default": "tab:green",
    "lowECS": "tab:blue",
    "highECS": "tab:orange",
}

SEASONS = ["ANN", "DJF", "JJA"]

# Climatology period (must match the years in the zppy climo filenames).
START_YEAR = 1985
END_YEAR = 2014
PERIOD_LABEL = f"{START_YEAR}_{END_YEAR}"

P_TARGET = 50000.0          # Pa
PA_S_TO_HPA_DAY = 864.0     # Pa/s -> hPa/day

# Default-ensemble omega500 contour drawn on omega difference panels
# (hPa/day; negative = ascent).
OMEGA_ASCENT_CONTOUR = -25.0

QUIVER_STRIDE = 8           # grid points between vectors (1 deg grid)
STIPPLE_STRIDE = 3          # grid points between stipple dots

# Map-figure geometry (inches). Panel height follows from the Robinson
# aspect ratio, so COL_GAP / ROW_GAP are the only inter-panel white space.
PANEL_W = 5.0               # width of one map panel
COL_GAP = 0.05              # horizontal gap between panels
ROW_GAP = 0.02              # vertical gap between a row and the next row's titles
TITLE_H = 0.26              # space above each panel for its title
SUPTITLE_H = 0.55           # space for the figure title
CBAR_GAP = 0.12             # gap between last panel column and colorbar
CBAR_W = 0.14               # colorbar width
CBAR_LABEL_W = 0.9          # room for colorbar tick labels + label

OUT_DIR = Path("plots/circulation")
CACHE_DIR = Path(os.environ.get("SCRATCH", ".")) / "xle_circulation_cache"

# Variables written to the per-member cache.
# Width of the member-spread band on the zonal-mean top row (in sigma).
SPREAD_NSIGMA = 2.0

# Upper/lower-tropospheric wind levels (hPa). 850 = low-level flow
# (trades, monsoons, low-level jets); 200 = subtropical/upper-level jets.
WIND_LEVELS = [850, 200]

DERIVED_VARS = (["u10", "ubot", "vbot", "taux", "tauy", "taumag", "omega500"]
                + [f"{c}{lev}" for lev in WIND_LEVELS for c in ("u", "v", "spd")])

# Map figure definitions.
MAP_FIGS = {
    "sfc_wind": dict(
        title="Surface wind  (shading: U10 speed; vectors: lowest-level wind)",
        shade="u10",
        vec=("ubot", "vbot"),
        units="m s$^{-1}$",
        cmap="viridis",
        symmetric=False,
        annotate_mean=True,
        # ERA5 has no mean 10 m speed, so compare speed of the mean vector
        # for both model and obs (mean speed >= |mean vector|; mixing them
        # would give a spurious positive bias).
        bias_shade="vector_speed",
        bias_note=r"$|\overline{\mathbf{v}}|$: model lowest level vs ERA5 10 m",
    ),
    "sfc_stress": dict(
        title=r"Surface wind stress  (shading: $|\tau|$; vectors: $\tau$)",
        shade="taumag",
        vec=("taux", "tauy"),
        units="N m$^{-2}$",
        cmap="viridis",
        symmetric=False,
        annotate_mean=True,
    ),
    **{
        f"wind{lev}": dict(
            title=(f"{lev} hPa wind  (shading: speed of climatological wind; vectors: wind)"),
            shade=f"spd{lev}",
            vec=(f"u{lev}", f"v{lev}"),
            units="m s$^{-1}$",
            cmap="viridis",
            symmetric=False,
            annotate_mean=True,
        )
        for lev in WIND_LEVELS
    },
    "omega500": dict(
        title=r"500 hPa $\omega$  (negative = ascent)",
        shade="omega500",
        vec=None,
        units="hPa day$^{-1}$",
        cmap="RdBu_r",
        symmetric=True,
        annotate_mean=False,
    ),
}

# ERA5 candidate variable names (first match wins).
OBS_CANDIDATES = {
    "u10": ["sfcWind", "si10", "U10", "wind_speed"],
    "ubot": ["uas", "u10", "UBOT"],
    "vbot": ["vas", "v10", "VBOT"],
    "taux": ["tauu", "TAUX", "iews", "metss"],
    "tauy": ["tauv", "TAUY", "inss", "mntss"],
    "omega": ["wap", "OMEGA", "w"],
    "ua": ["ua", "U", "u"],
    "va": ["va", "V", "v"],
}


# ── Numerical helpers ─────────────────────────────────────────────────────────

def interp_to_pressure(field: np.ndarray, p_mid: np.ndarray, p_target: float) -> np.ndarray:
    """
    Log-pressure linear interpolation of a (lev, lat, lon) field to one
    pressure level. Points where p_target lies outside the column (below
    ground) are NaN.
    """
    if np.nanmean(p_mid[0]) > np.nanmean(p_mid[-1]):
        field = field[::-1]
        p_mid = p_mid[::-1]

    nlev = p_mid.shape[0]
    k_hi = (p_mid < p_target).sum(axis=0)       # first level with p >= target
    k_lo = k_hi - 1
    valid = (k_lo >= 0) & (k_hi <= nlev - 1)

    k_lo_c = np.clip(k_lo, 0, nlev - 1)[None]
    k_hi_c = np.clip(k_hi, 0, nlev - 1)[None]

    f_lo = np.take_along_axis(field, k_lo_c, axis=0)[0]
    f_hi = np.take_along_axis(field, k_hi_c, axis=0)[0]
    lp_lo = np.log(np.take_along_axis(p_mid, k_lo_c, axis=0)[0])
    lp_hi = np.log(np.take_along_axis(p_mid, k_hi_c, axis=0)[0])

    denom = lp_hi - lp_lo
    with np.errstate(invalid="ignore", divide="ignore"):
        w = np.where(denom != 0, (np.log(p_target) - lp_lo) / denom, 0.0)

    out = f_lo + w * (f_hi - f_lo)
    out[~valid] = np.nan
    return out


def coslat_weights(lat: np.ndarray, nlon: int) -> np.ndarray:
    return np.repeat(np.cos(np.deg2rad(lat))[:, None], nlon, axis=1)


def weighted_mean(data: np.ndarray, lat: np.ndarray) -> float:
    w = coslat_weights(lat, data.shape[-1])
    m = np.isfinite(data)
    return float(np.sum(data[m] * w[m]) / np.sum(w[m]))


def weighted_rms(data: np.ndarray, lat: np.ndarray) -> float:
    return float(np.sqrt(weighted_mean(data ** 2, lat)))


def stress_sign(taux: np.ndarray, u: np.ndarray, label: str) -> int:
    """
    Return +1 if taux is already "stress on the surface" (same sign as the
    low-level zonal wind), else -1 (stress on the atmosphere; flip needed).
    """
    m = np.isfinite(taux) & np.isfinite(u)
    if np.sum(taux[m] * u[m]) < 0:
        print(f"  {label}: flipping TAUX/TAUY sign (stress on atmosphere -> on surface)")
        return -1
    print(f"  {label}: TAUX/TAUY already oriented as stress on surface")
    return 1


def welch_pvalues(a: np.ndarray, b: np.ndarray) -> np.ndarray:
    """Two-sided Welch t-test along axis 0."""
    if a.shape[0] < 2 or b.shape[0] < 2:
        return np.full(a.shape[1:], np.nan)
    with np.errstate(invalid="ignore", divide="ignore"):
        _, p = stats.ttest_ind(a, b, axis=0, equal_var=False)
    return np.asarray(p)


def significance_mask(p: np.ndarray, alpha: float, method: str) -> np.ndarray:
    """
    'local': p < alpha at each point.
    'fdr'  : Benjamini-Hochberg / Wilks (2016) false discovery rate control
             with alpha_FDR = alpha.
    """
    finite = np.isfinite(p)
    if method == "local":
        return finite & (p < alpha)

    pv = np.sort(p[finite])
    n = pv.size
    if n == 0:
        return np.zeros_like(p, dtype=bool)
    thresh_line = alpha * np.arange(1, n + 1) / n
    below = pv <= thresh_line
    if not below.any():
        return np.zeros_like(p, dtype=bool)
    p_crit = pv[np.nonzero(below)[0].max()]
    return finite & (p <= p_crit)


def nice_number(x: float) -> float:
    """Round x up to 1, 1.5, 2, 2.5, 3, 4, 5, 6, 8 x 10^n."""
    if not np.isfinite(x) or x <= 0:
        return 1.0
    e = np.floor(np.log10(x))
    f = x / 10 ** e
    for c in [1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]:
        if f <= c + 1e-9:
            return float(c * 10 ** e)
    return float(10 ** (e + 1))


def white_centered_cmap(vmax: float, white_frac: float = 0.08,
                        base_cmap: str = "RdBu_r", ncolors: int = 256):
    """Diverging colormap with a white band |x| <= white_frac*vmax."""
    base = plt.get_cmap(base_cmap, ncolors)
    colors = base(np.linspace(0, 1, ncolors))
    vals = np.linspace(-vmax, vmax, ncolors)
    colors[np.abs(vals) <= white_frac * vmax] = [1.0, 1.0, 1.0, 1.0]
    return mcolors.ListedColormap(colors), mcolors.Normalize(-vmax, vmax)


# ── Model loading ─────────────────────────────────────────────────────────────

def find_members(prefix: str) -> list[Path]:
    dirs = sorted(Path(p) for p in glob.glob(str(XLE_PARENT_DIR / f"{prefix}_[0-9][0-9][0-9][0-9]")))
    return [d for d in dirs if d.is_dir()]


def find_climo_file(member_dir: Path, season: str) -> Path | None:
    """
    Find the member's climo file for `season` covering START_YEAR-END_YEAR.

    zppy encodes the first/last month in the name, which depends on season
    (e.g. ANN 198501_201412, JJA 198506_201408, DJF 198501_201412), so only
    the years are matched. Some members also carry other periods
    (e.g. 199501_202412); those are ignored.
    """
    pattern = str(member_dir / CLIMO_SUBDIR /
                  f"{member_dir.name}_{season}_{START_YEAR}[0-9][0-9]_{END_YEAR}[0-9][0-9]_climo.nc")
    files = sorted(glob.glob(pattern))
    if not files:
        return None
    if len(files) > 1:
        raise RuntimeError(f"Multiple {season} climo files in {member_dir}: {files}")
    return Path(files[0])


def _squeeze_time(da: xr.DataArray) -> xr.DataArray:
    if "time" in da.dims:
        da = da.isel(time=0)
    return da


def derive_member_fields(path: str) -> dict:
    """
    Read one member climo file and return derived 2D fields (numpy arrays).
    Runs in a worker process.
    """
    with xr.open_dataset(path, decode_times=False) as ds:
        need = ["hyam", "hybm", "PS", "U", "V", "U10", "TAUX", "TAUY", "OMEGA"]
        missing = [v for v in need if v not in ds.variables]
        if missing:
            raise KeyError(f"{path}: missing variables {missing}")
        hyam = ds["hyam"].values.astype(np.float64)
        hybm = ds["hybm"].values.astype(np.float64)
        p0 = float(ds["P0"].values) if "P0" in ds else 100000.0
        ps = _squeeze_time(ds["PS"]).values.astype(np.float64)

        # Bottom model level = largest reference pressure.
        k_bot = int(np.argmax(hyam * p0 + hybm * 1.0e5))

        ubot = _squeeze_time(ds["U"].isel(lev=k_bot)).values
        vbot = _squeeze_time(ds["V"].isel(lev=k_bot)).values
        u10 = _squeeze_time(ds["U10"]).values
        taux = _squeeze_time(ds["TAUX"]).values
        tauy = _squeeze_time(ds["TAUY"]).values

        omega = _squeeze_time(ds["OMEGA"]).values.astype(np.float64)
        p_mid = hyam[:, None, None] * p0 + hybm[:, None, None] * ps[None, :, :]
        omega500 = interp_to_pressure(omega, p_mid, P_TARGET) * PA_S_TO_HPA_DAY

        # Winds on pressure levels (NaN where the level is below ground).
        u3d = _squeeze_time(ds["U"]).values.astype(np.float64)
        v3d = _squeeze_time(ds["V"]).values.astype(np.float64)
        plev_winds = {}
        for lev in WIND_LEVELS:
            u_p = interp_to_pressure(u3d, p_mid, lev * 100.0)
            v_p = interp_to_pressure(v3d, p_mid, lev * 100.0)
            plev_winds[f"u{lev}"] = u_p
            plev_winds[f"v{lev}"] = v_p
            # Speed of this member's climatological vector wind (directly
            # comparable to ERA5, which only provides climatological ua/va).
            plev_winds[f"spd{lev}"] = np.hypot(u_p, v_p)

        lat = ds["lat"].values
        lon = ds["lon"].values

    out = dict(
        u10=u10, ubot=ubot, vbot=vbot, taux=taux, tauy=tauy, omega500=omega500,
        **plev_winds,
    )
    out = {k: np.asarray(v, dtype=np.float32) for k, v in out.items()}
    out["lat"] = lat
    out["lon"] = lon
    return out


def load_ensemble_season(ens: str, season: str, max_members: int | None,
                         workers: int, refresh: bool) -> dict | None:
    """
    Return dict with 'members', 'lat', 'lon' and DERIVED_VARS arrays of shape
    (member, lat, lon). Uses / writes an npz cache.
    """
    prefix = ENSEMBLES[ens]
    member_dirs = find_members(prefix)
    files, members = [], []
    for d in member_dirs:
        f = find_climo_file(d, season)
        if f is None:
            print(f"  WARNING: no {season} climo for {d.name}")
            continue
        files.append(str(f))
        members.append(d.name)
    if max_members:
        files, members = files[:max_members], members[:max_members]
    if not files:
        print(f"  ERROR: no {season} climo files found for {prefix}")
        return None

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache = CACHE_DIR / f"{ens}_{season}_{PERIOD_LABEL}.npz"
    if cache.exists() and not refresh:
        z = np.load(cache, allow_pickle=False)
        if list(z["members"]) == members and all(v in z.files for v in DERIVED_VARS):
            print(f"  {DISPLAY_NAMES[ens]} {season}: {len(members)} members (cache {cache})")
            return {k: z[k] for k in z.files}
        print(f"  cache {cache} is stale; rebuilding")

    print(f"  {DISPLAY_NAMES[ens]} {season}: reading {len(files)} member files ...", flush=True)
    with ProcessPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(derive_member_fields, files))

    lat, lon = results[0]["lat"], results[0]["lon"]
    for r, m in zip(results, members):
        if r["u10"].shape != (lat.size, lon.size):
            raise RuntimeError(f"Grid mismatch for {m}")

    data = {v: np.stack([r[v] for r in results]) for v in DERIVED_VARS if v != "taumag"}

    # Orient stress once per ensemble, using the ensemble-mean fields.
    if stress_sign(data["taux"].mean(0), data["ubot"].mean(0), DISPLAY_NAMES[ens]) < 0:
        data["taux"], data["tauy"] = -data["taux"], -data["tauy"]
    data["taumag"] = np.hypot(data["taux"], data["tauy"])

    data["members"] = np.array(members)
    data["lat"], data["lon"] = lat, lon
    np.savez_compressed(cache, **data)
    print(f"  wrote cache {cache}")
    return data


# ── ERA5 loading ──────────────────────────────────────────────────────────────

def _std_latlon(da: xr.DataArray) -> xr.DataArray:
    ren = {}
    for c in da.dims:
        if c.lower() in ("latitude", "nav_lat", "y") and "lat" not in da.dims:
            ren[c] = "lat"
        if c.lower() in ("longitude", "nav_lon", "x") and "lon" not in da.dims:
            ren[c] = "lon"
    return da.rename(ren) if ren else da


def _regrid_to(da: xr.DataArray, lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    """Bilinear interpolation onto the model grid with cyclic longitude padding."""
    da = _std_latlon(_squeeze_time(da))
    da = da.assign_coords(lon=da["lon"] % 360).sortby("lon").sortby("lat")
    first = da.isel(lon=[0]).assign_coords(lon=da["lon"].values[[0]] + 360)
    last = da.isel(lon=[-1]).assign_coords(lon=da["lon"].values[[-1]] - 360)
    da = xr.concat([last, da, first], dim="lon")
    return da.interp(lat=lat, lon=lon).values.astype(np.float32)


def _first_var(ds: xr.Dataset, names: list[str]) -> str | None:
    for n in names:
        if n in ds.data_vars:
            return n
    return None


def _level_coord(da: xr.DataArray) -> str | None:
    for c in ("plev", "lev", "level", "pressure", "isobaricInhPa"):
        if c in da.dims:
            return c
    return None


def _select_pressure(da: xr.DataArray, target_pa: float) -> xr.DataArray:
    lc = _level_coord(da)
    if lc is None:
        return da
    levs = da[lc].values.astype(float)
    target = target_pa if np.nanmax(levs) > 2000 else target_pa / 100.0
    sel = da.sel({lc: target}, method="nearest")
    got = float(sel[lc].values)
    if abs(got - target) > 0.01 * target:
        print(f"  WARNING: ERA5 nearest level to {target} is {got}")
    return sel


def load_era5(season: str, lat: np.ndarray, lon: np.ndarray, obs_dir: Path) -> dict | None:
    files = sorted(glob.glob(str(obs_dir / f"*_{season}_*climo.nc")))
    if not files:
        print(f"  ERA5: no {season} climo in {obs_dir}; ERA5 panels will be blank")
        return None
    path = files[0]
    print(f"  ERA5 {season}: {path}")
    out = {"file": Path(path).name}
    m = re.search(r"_(\d{4})\d{2}_(\d{4})\d{2}_climo", Path(path).name)
    out["years"] = f"{m.group(1)}-{m.group(2)}" if m else ""

    with xr.open_dataset(path, decode_times=False) as ds:
        def get(key, plev=None):
            name = _first_var(ds, OBS_CANDIDATES[key])
            if name is None:
                return None, None
            da = ds[name]
            if plev is not None:
                da = _select_pressure(da, plev)
            elif _level_coord(da) is not None:
                return None, None
            return _regrid_to(da, lat, lon), name

        ubot, nu = get("ubot")
        vbot, nv = get("vbot")
        if ubot is None or vbot is None:
            # Fall back to 1000 hPa winds.
            ubot, nu = get("ua", plev=100000.0)
            vbot, nv = get("va", plev=100000.0)
            if ubot is not None:
                print("  ERA5: no uas/vas; using 1000 hPa ua/va for vectors")
        out["ubot"], out["vbot"] = ubot, vbot

        # Mean 10 m speed (usually absent from the E3SM Diags ERA5 climo;
        # the sfc_wind bias row then uses mean-vector speed from uas/vas).
        u10, _ = get("u10")
        out["u10"] = u10

        taux, _ = get("taux")
        tauy, _ = get("tauy")
        if taux is not None and tauy is not None and ubot is not None:
            if stress_sign(taux, ubot, "ERA5") < 0:
                taux, tauy = -taux, -tauy
        out["taux"], out["tauy"] = taux, tauy
        out["taumag"] = np.hypot(taux, tauy) if taux is not None else None

        om, nom = get("omega", plev=P_TARGET)
        if om is not None:
            units = str(ds[nom].attrs.get("units", "")).lower().replace(" ", "")
            if "day" in units or "d-1" in units:
                pass                                  # already hPa/day
            else:
                if "pa" not in units:
                    print(f"  ERA5: omega units '{units}' unrecognized; assuming Pa/s")
                om = om * PA_S_TO_HPA_DAY
        out["omega500"] = om

        for lev in WIND_LEVELS:
            u_p, _ = get("ua", plev=lev * 100.0)
            v_p, _ = get("va", plev=lev * 100.0)
            out[f"u{lev}"], out[f"v{lev}"] = u_p, v_p
            out[f"spd{lev}"] = np.hypot(u_p, v_p) if (u_p is not None and v_p is not None) else None

    missing = [k for k in ["ubot", "taux", "omega500"] + [f"u{l}" for l in WIND_LEVELS]
               if out.get(k) is None]
    if missing:
        print(f"  ERA5: missing {missing}; those ERA5 panels will be blank")
    return out


# ── Plotting ──────────────────────────────────────────────────────────────────

PROJ = ccrs.Robinson(central_longitude=180)
DATA_CRS = ccrs.PlateCarree()


def _setup_ax(ax, title: str):
    ax.set_global()
    ax.coastlines(linewidth=0.6)
    ax.gridlines(linewidth=0.3, color="gray", alpha=0.5)
    ax.set_title(title, fontsize=11, pad=3)


def _pcolor(ax, lat, lon, data, cmap, norm):
    data_c, lon_c = add_cyclic_point(data, coord=lon)
    return ax.pcolormesh(lon_c, lat, data_c, transform=DATA_CRS,
                         cmap=cmap, norm=norm, shading="auto")


def _quiver(ax, lat, lon, u, v, scale, stride=QUIVER_STRIDE):
    s = slice(stride // 2, None, stride)
    lon2, lat2 = np.meshgrid(lon[s], lat[s])
    return ax.quiver(lon2, lat2, u[s, s], v[s, s], transform=DATA_CRS,
                     scale=scale, scale_units="width", width=0.0018,
                     headwidth=3.5, color="k", zorder=5)


def _stipple(ax, lat, lon, sig, stride=STIPPLE_STRIDE):
    s = slice(stride // 2, None, stride)
    lon2, lat2 = np.meshgrid(lon[s], lat[s])
    m = sig[s, s]
    ax.scatter(lon2[m], lat2[m], s=1.5, c="k", marker=".", linewidths=0,
               transform=DATA_CRS, zorder=4)


def _annot(ax, text):
    # Lower-right corner of the axes lies outside the Robinson ellipse.
    ax.text(1.0, 0.0, text, transform=ax.transAxes, ha="right", va="bottom",
            fontsize=9, bbox=dict(facecolor="white", edgecolor="none",
                                  alpha=0.8, boxstyle="round,pad=0.2"))


def _blank(ax, text="ERA5 not available"):
    ax.text(0.5, 0.5, text, transform=ax.transAxes, ha="center", va="center",
            fontsize=11, color="gray")


def _finite_concat(arrays) -> np.ndarray:
    parts = [a[np.isfinite(a)].ravel() for a in arrays if a is not None]
    return np.concatenate(parts) if parts else np.array([1.0])


def _vec_scale(u_list, v_list, frac=0.03):
    """Scale so the 95th-percentile vector is `frac` of the panel width."""
    mags = _finite_concat([np.hypot(u, v) for u, v in zip(u_list, v_list)
                           if u is not None and v is not None])
    ref = nice_number(np.percentile(mags, 95)) if mags.size else 1.0
    return ref / frac, ref


def _diff_style(arrays):
    vmax = nice_number(np.percentile(np.abs(_finite_concat(arrays)), 99))
    return white_centered_cmap(vmax)


def _add_quiver(ax, lat, lon, uv, scale, ref):
    if uv is None or uv[0] is None or uv[1] is None:
        return
    q = _quiver(ax, lat, lon, uv[0], uv[1], scale)
    # Lower-left corner of the axes lies outside the Robinson ellipse.
    ax.quiverkey(q, 0.03, 0.04, ref, f"{ref:g}", labelpos="E",
                 coordinates="axes", fontproperties={"size": 8})


def plot_map_figure(fig_key, season, ens_data, era5, sig, lat, lon, out_file, dpi):
    """
    Layout (GridSpec with 6 columns so the bottom row can be centered):

      row 0: Default | Low-ECS | High-ECS                 (fields)
      row 1: Default-ERA5 | Low-ECS-ERA5 | High-ECS-ERA5  (bias; omitted if no ERA5)
      row 2:      Low-ECS - Default | High-ECS - Default  (stippled)

    Each row has its own colorbar.
    """
    spec = MAP_FIGS[fig_key]
    sv = spec["shade"]
    vec = spec["vec"]
    ens_order = [e for e in ENSEMBLES if e in ens_data]

    means = {e: ens_data[e][sv].mean(0) for e in ens_order}
    vmeans = ({e: (ens_data[e][vec[0]].mean(0), ens_data[e][vec[1]].mean(0))
               for e in ens_order} if vec else {})

    obs_vec = (era5.get(vec[0]), era5.get(vec[1])) if (era5 and vec) else (None, None)
    have_obs_vec = obs_vec[0] is not None and obs_vec[1] is not None

    # Quantity shaded in the bias row (usually the same as the top row).
    if spec.get("bias_shade") == "vector_speed":
        obs = np.hypot(*obs_vec) if have_obs_vec else None
        model_b = {e: np.hypot(*vmeans[e]) for e in ens_order}
    else:
        obs = era5.get(sv) if era5 else None
        model_b = means
    have_obs = obs is not None

    bias = {e: model_b[e] - obs for e in ens_order} if have_obs else {}
    vbias = ({e: (vmeans[e][0] - obs_vec[0], vmeans[e][1] - obs_vec[1]) for e in ens_order}
             if (vec and have_obs_vec) else {})

    diffs = {e: means[e] - means["default"] for e in ("lowECS", "highECS") if e in means}
    vdiffs = ({e: (vmeans[e][0] - vmeans["default"][0], vmeans[e][1] - vmeans["default"][1])
               for e in diffs} if vec else {})

    # ── Color / vector scales ──
    field_vals = _finite_concat(list(means.values()))
    if spec["symmetric"]:
        fmax = nice_number(np.percentile(np.abs(field_vals), 98))
        fnorm = mcolors.Normalize(-fmax, fmax)
    else:
        fmax = nice_number(np.percentile(field_vals, 99))
        fnorm = mcolors.Normalize(0, fmax)
    fcmap = plt.get_cmap(spec["cmap"])
    bcmap, bnorm = _diff_style(list(bias.values())) if bias else (None, None)
    dcmap, dnorm = _diff_style(list(diffs.values()))

    if vec:
        fscale, fref = _vec_scale([v[0] for v in vmeans.values()],
                                  [v[1] for v in vmeans.values()])
        if vbias:
            bscale, bref = _vec_scale([v[0] for v in vbias.values()],
                                      [v[1] for v in vbias.values()])
        dscale, dref = _vec_scale([v[0] for v in vdiffs.values()],
                                  [v[1] for v in vdiffs.values()])

    # ── Figure: explicit layout (inches) ──
    # Panels are sized to the exact Robinson aspect ratio, so the only white
    # space is COL_GAP / ROW_GAP (tune those to taste).
    nrows = 3 if have_obs else 2
    aspect = (PROJ.x_limits[1] - PROJ.x_limits[0]) / (PROJ.y_limits[1] - PROJ.y_limits[0])
    pw, ph = PANEL_W, PANEL_W / aspect
    grid_w = 3 * pw + 2 * COL_GAP
    fig_w = grid_w + CBAR_GAP + CBAR_W + CBAR_LABEL_W
    fig_h = SUPTITLE_H + nrows * (TITLE_H + ph) + (nrows - 1) * ROW_GAP
    fig = plt.figure(figsize=(fig_w, fig_h))
    row_axes = []

    def add_row(r, ncols):
        y0 = fig_h - SUPTITLE_H - (r + 1) * (TITLE_H + ph) - r * ROW_GAP
        x_off = (grid_w - (ncols * pw + (ncols - 1) * COL_GAP)) / 2.0
        axs = []
        for c in range(ncols):
            x0 = x_off + c * (pw + COL_GAP)
            axs.append(fig.add_axes([x0 / fig_w, y0 / fig_h, pw / fig_w, ph / fig_h],
                                    projection=PROJ))
        row_axes.append((axs, y0))
        return axs

    three = 3

    # Row 0: ensemble-mean fields
    im_f = None
    for ax, e in zip(add_row(0, three), ENSEMBLES):
        if e not in means:
            _setup_ax(ax, DISPLAY_NAMES[e])
            _blank(ax, "not loaded")
            continue
        n = ens_data[e]["u10"].shape[0]
        _setup_ax(ax, f"{DISPLAY_NAMES[e]} ensemble mean (n={n})")
        im_f = _pcolor(ax, lat, lon, means[e], fcmap, fnorm)
        if vec:
            _add_quiver(ax, lat, lon, vmeans[e], fscale, fref)
        if spec["annotate_mean"]:
            _annot(ax, f"mean = {weighted_mean(means[e], lat):.3g}")

    # Row 1: minus ERA5
    im_b = None
    if have_obs:
        years = f" ({era5['years']})" if era5.get("years") else ""
        for ax, e in zip(add_row(1, three), ENSEMBLES):
            _setup_ax(ax, f"{DISPLAY_NAMES[e]} $-$ ERA5{years}")
            if e not in bias:
                _blank(ax, "not loaded")
                continue
            im_b = _pcolor(ax, lat, lon, bias[e], bcmap, bnorm)
            if vec and vbias:
                _add_quiver(ax, lat, lon, vbias[e], bscale, bref)
            _annot(ax, f"bias = {weighted_mean(bias[e], lat):.3g}, "
                       f"RMSE = {weighted_rms(bias[e], lat):.3g}")

    # Last row: ECS variants minus Default (centered)
    im_d = None
    for ax, e in zip(add_row(nrows - 1, 2), ("lowECS", "highECS")):
        _setup_ax(ax, f"{DISPLAY_NAMES[e]} $-$ Default")
        if e not in diffs:
            _blank(ax, "not loaded")
            continue
        im_d = _pcolor(ax, lat, lon, diffs[e], dcmap, dnorm)
        if e in sig:
            _stipple(ax, lat, lon, sig[e])
        if vec:
            _add_quiver(ax, lat, lon, vdiffs[e], dscale, dref)
        if fig_key == "omega500" and OMEGA_ASCENT_CONTOUR is not None:
            d, lon_c = add_cyclic_point(means["default"], coord=lon)
            ax.contour(lon_c, lat, d, levels=[OMEGA_ASCENT_CONTOUR], colors="0.25",
                       linewidths=0.6, transform=DATA_CRS)
        _annot(ax, f"RMS = {weighted_rms(diffs[e], lat):.3g}")

    # ── Colorbars (one per row, to the right) ──
    def cbar(im, row, label, extend):
        if im is None:
            return
        _, y0 = row
        h = 0.85 * ph
        cax = fig.add_axes([(grid_w + CBAR_GAP) / fig_w, (y0 + (ph - h) / 2) / fig_h,
                            CBAR_W / fig_w, h / fig_h])
        cb = fig.colorbar(im, cax=cax, orientation="vertical", extend=extend)
        cb.set_label(label, fontsize=10)
        cb.ax.tick_params(labelsize=9)

    units = spec["units"]
    cbar(im_f, row_axes[0], units, "both" if spec["symmetric"] else "max")
    if have_obs:
        blab = f"model $-$ ERA5 ({units})"
        if spec.get("bias_note"):
            blab += "\n" + spec["bias_note"]
        cbar(im_b, row_axes[1], blab, "both")
    dlab = f"ECS variant $-$ Default ({units})"
    if fig_key == "omega500" and OMEGA_ASCENT_CONTOUR is not None:
        dlab += f"\ncontour: Default $\\omega_{{500}}$ = {OMEGA_ASCENT_CONTOUR:g}"
    cbar(im_d, row_axes[-1], dlab, "both")

    obs_note = "" if have_obs else "   (ERA5 not available: bias row omitted)"
    fig.suptitle(f"{spec['title']} \u2014 {season}, {PERIOD_LABEL.replace('_', '-')}"
                 f"\nstippling (bottom row): {sig.get('_label', '')}{obs_note}",
                 fontsize=13, x=(grid_w / 2) / fig_w, y=1.0 - 0.05 / fig_h, va="top")
    out_file.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_file, dpi=dpi, bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {out_file}")


def plot_zonal_figure(season, ens_data, era5, lat, out_file, dpi):
    """2x4: ensemble-mean zonal means (top) and differences from Default with 95% CI (bottom)."""
    panels = [
        ("ubot", "Lowest-level zonal wind", "m s$^{-1}$", "ubot"),
        ("taux", r"Zonal surface stress $\tau_x$", "N m$^{-2}$", "taux"),
        ("omega500", r"500 hPa $\omega$ (axis inverted: ascent up)", "hPa day$^{-1}$", "omega500"),
        ("u200", "200 hPa zonal wind", "m s$^{-1}$", "u200"),
    ]
    fig, axes = plt.subplots(2, len(panels), figsize=(5.3 * len(panels), 8.5),
                             sharex=True, layout="constrained")

    for j, (var, title, units, obs_key) in enumerate(panels):
        ax, axd = axes[0, j], axes[1, j]
        zm = {e: np.nanmean(d[var], axis=-1) for e, d in ens_data.items()}   # (member, lat)

        for e, z in zm.items():
            # Member spread of the 30-yr climatology (internal variability).
            # It is small relative to the zonal-mean structure, so the band is
            # drawn at +/- SPREAD_NSIGMA sigma with a thin line on top.
            mu = z.mean(0)
            sd = z.std(0, ddof=1) if z.shape[0] > 1 else np.zeros(z.shape[1])
            ax.fill_between(lat, mu - SPREAD_NSIGMA * sd, mu + SPREAD_NSIGMA * sd,
                            color=ENS_COLORS[e], alpha=0.35, lw=0)
            ax.plot(lat, mu, color=ENS_COLORS[e], lw=1.0,
                    label=f"{DISPLAY_NAMES[e]} (n={z.shape[0]})")

            if e != "default" and "default" in zm:
                zd = zm["default"]
                diff = mu - zd.mean(0)
                se = np.sqrt(z.var(0, ddof=1) / z.shape[0] + zd.var(0, ddof=1) / zd.shape[0]) \
                    if min(z.shape[0], zd.shape[0]) > 1 else np.zeros_like(diff)
                axd.plot(lat, diff, color=ENS_COLORS[e], lw=1.6,
                         label=f"{DISPLAY_NAMES[e]} $-$ Default")
                axd.fill_between(lat, diff - 1.96 * se, diff + 1.96 * se,
                                 color=ENS_COLORS[e], alpha=0.25, lw=0)

        if era5 and era5.get(obs_key) is not None:
            ax.plot(lat, np.nanmean(era5[obs_key], axis=-1), color="k", lw=1.4, label="ERA5")

        ax.axhline(0, color="0.5", lw=0.6)
        axd.axhline(0, color="0.5", lw=0.6)
        ax.set_title(title)
        ax.set_ylabel(units)
        axd.set_ylabel(f"difference ({units})")
        axd.set_xlabel("latitude")
        axd.set_xlim(-90, 90)
        axd.set_xticks(range(-90, 91, 30))
        if var == "omega500":
            ax.invert_yaxis()
            axd.invert_yaxis()
        if j == 0:
            ax.legend(fontsize=9)
            axd.legend(fontsize=9)

    fig.suptitle(f"Zonal-mean circulation \u2014 {season}, {PERIOD_LABEL.replace('_', '-')}"
                 f"\nshading: top, \u00b1{SPREAD_NSIGMA:g}\u03c3 member spread; "
                 "bottom, 95% CI of the ensemble-mean difference (Welch)",
                 fontsize=13)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_file, dpi=dpi, bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {out_file}")


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--seasons", nargs="+", default=SEASONS)
    p.add_argument("--obs-dir", type=Path, default=OBS_DIR)
    p.add_argument("--no-obs", action="store_true", help="Skip ERA5.")
    p.add_argument("--out-dir", type=Path, default=OUT_DIR)
    p.add_argument("--cache-dir", type=Path, default=CACHE_DIR)
    p.add_argument("--refresh-cache", action="store_true")
    p.add_argument("--max-members", type=int, default=None,
                   help="Use only the first N members per ensemble (testing).")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--stipple-method", choices=["local", "fdr"], default="local")
    p.add_argument("--alpha", type=float, default=0.05)
    p.add_argument("--dpi", type=int, default=300)
    return p.parse_args()


def main():
    global CACHE_DIR
    args = parse_args()
    CACHE_DIR = args.cache_dir

    for season in args.seasons:
        print(f"\n=== {season} ===")
        ens_data = {}
        for ens in ENSEMBLES:
            d = load_ensemble_season(ens, season, args.max_members, args.workers,
                                     args.refresh_cache)
            if d is not None:
                ens_data[ens] = d
        if "default" not in ens_data:
            print(f"  Default ensemble missing for {season}; skipping season.")
            continue

        lat = ens_data["default"]["lat"]
        lon = ens_data["default"]["lon"]
        era5 = None if args.no_obs else load_era5(season, lat, lon, args.obs_dir)

        for fig_key, spec in MAP_FIGS.items():
            sv = spec["shade"]
            sig = {"_label": (f"Welch t-test p < {args.alpha:g}" if args.stipple_method == "local"
                              else f"Welch t-test, FDR \u03b1 = {args.alpha:g}")}
            for e in ("lowECS", "highECS"):
                if e in ens_data:
                    p = welch_pvalues(ens_data[e][sv], ens_data["default"][sv])
                    sig[e] = significance_mask(p, args.alpha, args.stipple_method)
            out = args.out_dir / f"{fig_key}_{season}_ensmean_maps_{PERIOD_LABEL}.png"
            plot_map_figure(fig_key, season, ens_data, era5, sig, lat, lon, out, args.dpi)

        plot_zonal_figure(season, ens_data, era5, lat,
                          args.out_dir / f"zonalmean_circulation_{season}_{PERIOD_LABEL}.png",
                          args.dpi)


if __name__ == "__main__":
    main()
