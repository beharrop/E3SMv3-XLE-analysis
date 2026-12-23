#!/usr/bin/env python3
"""
Hadley and Walker circulation diagnostics for the E3SM v3.XLE large ensembles
(Default, Low-ECS, High-ECS) with ERA5 as reference.

Part 1: climatology (1985-2014, from per-member zppy climo files)
-----------------------------------------------------------------
Hadley circulation
    Meridional mass streamfunction
        psi(lat, p) = (2 pi a cos(lat) / g) * integral_0^p [v] dp'
    where [v] is the zonal-mean meridional wind on pressure levels.
    Below-ground points carry no mass flux (treated as zero in the zonal
    mean). Units: 1e10 kg/s.
    Metrics, per member (from psi at 500 hPa, TropD-style; see hadley_metrics):
        - ITCZ    : psi500 zero crossing (- to +, going north) within 25S-25N
        - NH edge : first psi500 zero crossing poleward of the northern-cell max
        - SH edge : first psi500 zero crossing poleward of the southern-cell min
        - northern-cell strength : max psi   (850-300 hPa, ITCZ to NH edge)
        - southern-cell strength : max -psi  (850-300 hPa, SH edge to ITCZ)

Walker circulation
    Equatorial (5S-5N, cos-weighted) longitude-pressure section of omega
    (shading, hPa/day) with (u, -omega) arrows.
    Indices, per member:
        - dSLP   = SLP(EP) - SLP(WP)        (Vecchi et al. 2006), hPa
        - domega = omega500(EP) - omega500(WP), hPa/day
      EP box: 5S-5N, 160W-80W.  WP box: 5S-5N, 80E-160E.
      Larger values = stronger Pacific Walker circulation.

Part 2: Walker trends
---------------------
Linear trend of seasonal-mean dSLP over a common window (default 1979-2014)
for every member, from monthly PSL time series, compared with ERA5. This asks
whether the observed Walker strengthening lies within each ensemble's spread.

Member PSL time series are searched for in, in order:
    <member>/post/atm/180x360_aave/ts/monthly/*/PSL_*.nc
    <member>/post/atm/180x360_aave/cmip_ts/monthly/**/psl_*.nc
ERA5 monthly psl time series: --era5-ts-dir (default below).

Outputs (default plots/hadley_walker/)
--------------------------------------
    hadley_psi_{S}_1985_2014.png       psi sections
    walker_section_{S}_1985_2014.png   equatorial omega + (u, -omega) arrows
    hadley_walker_metrics_{S}_1985_2014.png  + metrics_{S}_1985_2014.csv
    walker_dslp_trend_{S}_{Y0}_{Y1}.png      + walker_dslp_trends_{S}_{Y0}_{Y1}.csv

Section layout (same as the circulation maps):
    Default            | Low-ECS            | High-ECS            ensemble means
    Default - ERA5     | Low-ECS - ERA5     | High-ECS - ERA5     bias
             Low-ECS - Default  | High-ECS - Default              stippled (Welch p<0.05)

Usage
-----
    salloc -q interactive -C cpu -N 1 -t 01:00:00
    source /global/common/software/e3sm/anaconda_envs/load_latest_e3sm_unified_pm-cpu.sh
    python hadley_walker.py --seasons ANN --max-members 3 --dpi 120   # quick test
    python hadley_walker.py --workers 16                              # full
    python hadley_walker.py --skip-trends        # climatology only
    python hadley_walker.py --skip-climo --trend-years 1979 2024

Shares helpers/configuration with spatial_map_circulation.py (same directory).
"""

import argparse
import csv
import glob
import os
import re
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import xarray as xr

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.colors as mcolors

from spatial_map_circulation import (
    DISPLAY_NAMES,
    ENS_COLORS,
    ENSEMBLES,
    OBS_DIR,
    PA_S_TO_HPA_DAY,
    PERIOD_LABEL,
    XLE_PARENT_DIR,
    _first_var,
    _level_coord,
    _squeeze_time,
    _std_latlon,
    find_climo_file,
    find_members,
    interp_to_pressure,
    nice_number,
    significance_mask,
    welch_pvalues,
    white_centered_cmap,
)


# ── Configuration ─────────────────────────────────────────────────────────────

SEASONS = ["ANN", "DJF", "JJA"]

# Pressure levels (hPa) for sections. Subset of CMIP plev19, so ERA5 levels
# match exactly.
PLEVS_HPA = np.array([1000, 925, 850, 700, 600, 500, 400, 300, 250, 200,
                      150, 100, 70, 50], dtype=float)

EARTH_RADIUS = 6.371e6      # m
GRAVITY = 9.80616           # m s-2
PSI_UNIT = 1.0e10           # kg/s

# Walker boxes (lat_min, lat_max, lon_min, lon_max), lon in 0-360.
EP_BOX = (-5.0, 5.0, 200.0, 280.0)     # 160W-80W
WP_BOX = (-5.0, 5.0, 80.0, 160.0)      # 80E-160E
EQ_BAND = (-5.0, 5.0)                  # Walker section averaging band

# Vertical arrow component = -omega (hPa/day) * this factor, so that typical
# vertical (~50 hPa/day) and zonal (~10 m/s) components are comparable.
OMEGA_ARROW_FACTOR = 0.2
WALKER_ARROW_LON_STRIDE = 10           # degrees between arrows

TREND_YEARS = (1979, 2014)

ERA5_TS_DIR = Path(
    "/global/cfs/cdirs/e3sm/diagnostics/observations/Atm/time-series/ERA5"
)

OUT_DIR = Path("plots/hadley_walker")
CACHE_DIR = Path(os.environ.get("SCRATCH", ".")) / "xle_hadley_walker_cache"

CLIMO_KEYS = ["psi", "u_eq", "w_eq", "dslp", "domega"]


# ── Numerical helpers ─────────────────────────────────────────────────────────

def interp_above_ground(f3, p_mid, ps, p_target):
    """
    interp_to_pressure, plus constant extrapolation of the lowest model level
    down to the surface: levels between the lowest mid-level (~990 hPa) and
    PS (e.g. 1000 hPa over most oceans) would otherwise be NaN. Levels below
    the surface (p_target > PS) stay NaN.
    """
    out = interp_to_pressure(f3, p_mid, p_target)
    k_bot = int(np.argmax(np.nanmean(p_mid, axis=(1, 2))))
    fill = np.isnan(out) & (p_target > p_mid[k_bot]) & (p_target <= ps)
    out[fill] = f3[k_bot][fill]
    return out


def zonal_mean_mass_flux(v_p: np.ndarray) -> np.ndarray:
    """Zonal mean of (p, lat, lon) with below-ground (NaN) points as zero flux."""
    return np.nansum(v_p, axis=-1) / v_p.shape[-1]


def streamfunction(vbar: np.ndarray, lat: np.ndarray, plev_pa: np.ndarray) -> np.ndarray:
    """
    psi(p, lat) from zonal-mean v(p, lat); integrated from the model top
    (p=0, psi=0) downward with the trapezoid rule. Returns units of PSI_UNIT.
    """
    order = np.argsort(plev_pa)                     # top -> bottom
    p = np.concatenate([[0.0], plev_pa[order]])
    v = np.concatenate([np.zeros((1, vbar.shape[1])), vbar[order]], axis=0)
    dp = np.diff(p)[:, None]
    integ = np.concatenate([np.zeros((1, v.shape[1])),
                            np.cumsum(0.5 * (v[1:] + v[:-1]) * dp, axis=0)], axis=0)[1:]
    psi_sorted = 2 * np.pi * EARTH_RADIUS * np.cos(np.deg2rad(lat))[None, :] / GRAVITY * integ
    psi = np.empty_like(psi_sorted)
    psi[order] = psi_sorted
    return psi / PSI_UNIT


def band_mean_lat(field: np.ndarray, lat: np.ndarray, band=EQ_BAND) -> np.ndarray:
    """cos-weighted mean over lat band of (..., lat, lon) -> (..., lon)."""
    m = (lat >= band[0]) & (lat <= band[1])
    w = np.cos(np.deg2rad(lat[m]))
    f = field[..., m, :]
    valid = np.isfinite(f)
    wsum = np.sum(np.where(valid, w[:, None], 0.0), axis=-2)
    with np.errstate(invalid="ignore"):
        return np.nansum(f * w[:, None], axis=-2) / wsum


def box_mean(field2d: np.ndarray, lat: np.ndarray, lon: np.ndarray, box) -> float:
    la0, la1, lo0, lo1 = box
    lon360 = lon % 360
    mlat = (lat >= la0) & (lat <= la1)
    mlon = (lon360 >= lo0) & (lon360 <= lo1)
    sub = field2d[np.ix_(mlat, mlon)]
    w = np.repeat(np.cos(np.deg2rad(lat[mlat]))[:, None], mlon.sum(), axis=1)
    ok = np.isfinite(sub)
    return float(np.sum(sub[ok] * w[ok]) / np.sum(w[ok])) if ok.any() else np.nan


def _sign_changes(y: np.ndarray, i0: int, i1: int, up: bool) -> list[int]:
    """Indices i in [i0, i1) with y[i] < 0 <= y[i+1] (up) or y[i] > 0 >= y[i+1]."""
    out = []
    for i in range(max(i0, 0), min(i1, y.size - 1)):
        a, b = y[i], y[i + 1]
        if not (np.isfinite(a) and np.isfinite(b)):
            continue
        if (up and a < 0 <= b) or (not up and a > 0 >= b):
            out.append(i)
    return out


def _interp_zero(y, x, i) -> float:
    a, b = y[i], y[i + 1]
    return float(x[i] + (x[i + 1] - x[i]) * a / (a - b)) if a != b else float(x[i])


def hadley_metrics(psi: np.ndarray, lat: np.ndarray, plev_hpa: np.ndarray) -> dict:
    """
    Hadley-cell metrics from psi(p, lat) in PSI_UNIT (northern cell positive,
    southern cell negative).

    1. ITCZ: within 25S-25N, the zero crossing of psi500 from negative (south,
       southern cell) to positive (north, northern cell). If several, the one
       with the largest psi500 range within +/-15 deg is used. Anchoring on
       this crossing keeps the Ferrel cells (which have the opposite sign to
       the adjacent Hadley cell) out of every other metric; previously the
       SH Ferrel cell could be mistaken for the northern cell in JJA.
    2. NH edge: first positive-to-negative crossing of psi500 poleward of the
       psi500 maximum between the ITCZ and 50N. SH edge analogously.
    3. Cell strengths: max psi (northern) / -min psi (southern) over
       850-300 hPa between the ITCZ and the respective edge.
    """
    if lat[0] > lat[-1]:
        lat = lat[::-1]
        psi = psi[:, ::-1]
    k500 = int(np.argmin(np.abs(plev_hpa - 500)))
    p5 = psi[k500]
    nan = dict(N_cell_strength=np.nan, S_cell_strength=np.nan,
               NH_edge=np.nan, SH_edge=np.nan, ITCZ_lat=np.nan)

    idx = np.arange(lat.size)
    band = idx[(lat >= -25) & (lat <= 25)]
    cands = _sign_changes(p5, band[0], band[-1] + 1, up=True)
    if not cands:
        return nan

    def amplitude(i):
        w = (lat >= lat[i] - 15) & (lat <= lat[i] + 15)
        return np.nanmax(p5[w]) - np.nanmin(p5[w])

    i_itcz = max(cands, key=amplitude)
    itcz = _interp_zero(p5, lat, i_itcz)
    out = dict(nan, ITCZ_lat=itcz)

    # Northern cell / edge
    north = idx[(lat > itcz) & (lat <= 50)]
    i_nmax = north[np.nanargmax(p5[north])]
    down = _sign_changes(p5, i_nmax, lat.size - 1, up=False)
    out["NH_edge"] = _interp_zero(p5, lat, down[0]) if down else np.nan

    # Southern cell / edge: going north, psi500 changes from >0 (SH Ferrel)
    # to <0 (southern Hadley cell); take the crossing nearest the cell min.
    south = idx[(lat < itcz) & (lat >= -50)]
    i_smin = south[np.nanargmin(p5[south])]
    downs = _sign_changes(p5, 0, i_smin, up=False)
    out["SH_edge"] = _interp_zero(p5, lat, downs[-1]) if downs else np.nan

    pmask = (plev_hpa >= 300) & (plev_hpa <= 850)
    n_hi = out["NH_edge"] if np.isfinite(out["NH_edge"]) else 50.0
    s_lo = out["SH_edge"] if np.isfinite(out["SH_edge"]) else -50.0
    nmask = (lat >= itcz) & (lat <= n_hi)
    smask = (lat >= s_lo) & (lat <= itcz)
    out["N_cell_strength"] = float(np.nanmax(psi[np.ix_(pmask, nmask)]))
    out["S_cell_strength"] = float(-np.nanmin(psi[np.ix_(pmask, smask)]))
    return out


METRIC_INFO = {
    "N_cell_strength": ("Northern Hadley cell strength", r"$10^{10}$ kg s$^{-1}$"),
    "S_cell_strength": ("Southern Hadley cell strength", r"$10^{10}$ kg s$^{-1}$"),
    "NH_edge": ("NH Hadley edge (ψ500 = 0)", "°N"),
    "SH_edge": ("SH Hadley edge (ψ500 = 0)", "°N"),
    "ITCZ_lat": ("ITCZ latitude (ψ500 = 0)", "°N"),
    "dslp": ("Walker ΔSLP (EP − WP)", "hPa"),
    "domega": ("Walker Δω500 (EP − WP)", "hPa day$^{-1}$"),
}


# ── Climatology: per-member derivation ────────────────────────────────────────

def derive_member(path: str) -> dict:
    """Read one member climo file; return psi, equatorial u/omega, indices."""
    with xr.open_dataset(path, decode_times=False) as ds:
        need = ["hyam", "hybm", "PS", "U", "V", "OMEGA"]
        missing = [v for v in need if v not in ds.variables]
        if missing:
            raise KeyError(f"{path}: missing {missing}")
        hyam = ds["hyam"].values.astype(np.float64)
        hybm = ds["hybm"].values.astype(np.float64)
        p0 = float(ds["P0"].values) if "P0" in ds else 100000.0
        ps = _squeeze_time(ds["PS"]).values.astype(np.float64)
        p_mid = hyam[:, None, None] * p0 + hybm[:, None, None] * ps[None]
        lat = ds["lat"].values
        lon = ds["lon"].values

        fields = {}
        for name in ("U", "V", "OMEGA"):
            f3 = _squeeze_time(ds[name]).values.astype(np.float64)
            fields[name] = np.stack([interp_above_ground(f3, p_mid, ps, p * 100.0)
                                     for p in PLEVS_HPA])      # (p, lat, lon)
        psl = (_squeeze_time(ds["PSL"]).values.astype(np.float64)
               if "PSL" in ds else None)

    return _derive_common(fields["U"], fields["V"], fields["OMEGA"] * PA_S_TO_HPA_DAY,
                          psl, lat, lon)


def _derive_common(u_p, v_p, w_p_hpa_day, psl_pa, lat, lon) -> dict:
    psi = streamfunction(zonal_mean_mass_flux(v_p), lat, PLEVS_HPA * 100.0)
    k500 = int(np.argmin(np.abs(PLEVS_HPA - 500)))
    om5 = w_p_hpa_day[k500]
    if psl_pa is not None:
        dslp = (box_mean(psl_pa, lat, lon, EP_BOX) - box_mean(psl_pa, lat, lon, WP_BOX)) / 100.0
    else:
        dslp = np.nan
    domega = box_mean(om5, lat, lon, EP_BOX) - box_mean(om5, lat, lon, WP_BOX)
    out = dict(
        psi=psi.astype(np.float32),
        u_eq=band_mean_lat(u_p, lat).astype(np.float32),
        w_eq=band_mean_lat(w_p_hpa_day, lat).astype(np.float32),
        dslp=np.float32(dslp),
        domega=np.float32(domega),
        lat=lat, lon=lon,
    )
    return out


def load_climo(ens: str, season: str, max_members, workers: int, refresh: bool):
    members, files = [], []
    for d in find_members(ENSEMBLES[ens]):
        f = find_climo_file(d, season)
        if f is None:
            print(f"  WARNING: no {season} climo for {d.name}")
            continue
        members.append(d.name)
        files.append(str(f))
    if max_members:
        members, files = members[:max_members], files[:max_members]
    if not files:
        print(f"  ERROR: no {season} climo for {ENSEMBLES[ens]}")
        return None

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache = CACHE_DIR / f"climo_{ens}_{season}_{PERIOD_LABEL}.npz"
    if cache.exists() and not refresh:
        z = np.load(cache)
        if list(z["members"]) == members and np.array_equal(z["plev"], PLEVS_HPA):
            print(f"  {DISPLAY_NAMES[ens]} {season}: {len(members)} members (cache)")
            return {k: z[k] for k in z.files}
        print(f"  cache {cache.name} stale; rebuilding")

    print(f"  {DISPLAY_NAMES[ens]} {season}: reading {len(files)} files ...", flush=True)
    with ProcessPoolExecutor(max_workers=workers) as pool:
        res = list(pool.map(derive_member, files))
    if any(np.isnan(r["dslp"]) for r in res):
        print("  WARNING: PSL missing in some climo files; dSLP is NaN there")
    data = {k: np.stack([r[k] for r in res]) for k in CLIMO_KEYS}
    data.update(members=np.array(members), lat=res[0]["lat"], lon=res[0]["lon"],
                plev=PLEVS_HPA)
    np.savez_compressed(cache, **data)
    return data


# ── Climatology: ERA5 ─────────────────────────────────────────────────────────

def _era5_plev_field(ds, names, ps_pa):
    name = _first_var(ds, names)
    if name is None:
        return None, None
    da = _std_latlon(_squeeze_time(ds[name]))
    lc = _level_coord(da)
    levs = da[lc].values.astype(float)
    scale = 1.0 if np.nanmax(levs) > 2000 else 100.0          # -> Pa
    out = []
    for p in PLEVS_HPA:
        k = int(np.argmin(np.abs(levs * scale - p * 100.0)))
        if abs(levs[k] * scale - p * 100.0) > 1.0:
            raise ValueError(f"ERA5 {name}: level {p} hPa not found")
        f = da.isel({lc: k}).values.astype(np.float64)
        if ps_pa is not None:
            f = np.where(p * 100.0 > ps_pa, np.nan, f)        # below ground
        out.append(f)
    return np.stack(out), name


def load_era5_climo(season: str, obs_dir: Path):
    files = sorted(glob.glob(str(obs_dir / f"*_{season}_*climo.nc")))
    if not files:
        print(f"  ERA5: no {season} climo in {obs_dir}")
        return None
    path = files[0]
    print(f"  ERA5 {season}: {path}")
    with xr.open_dataset(path, decode_times=False) as ds:
        ds = ds.rename({k: v for k, v in {"latitude": "lat", "longitude": "lon"}.items()
                        if k in ds.dims})
        if ds["lat"][0] > ds["lat"][-1]:
            ds = ds.isel(lat=slice(None, None, -1))
        lat, lon = ds["lat"].values, ds["lon"].values
        ps = _squeeze_time(ds["ps"]).values.astype(np.float64) if "ps" in ds else None
        u, _ = _era5_plev_field(ds, ["ua", "U"], ps)
        v, _ = _era5_plev_field(ds, ["va", "V"], ps)
        w, wname = _era5_plev_field(ds, ["wap", "OMEGA"], ps)
        psl = _squeeze_time(ds["psl"]).values.astype(np.float64) if "psl" in ds else None
        if w is not None:
            units = str(ds[wname].attrs.get("units", "")).lower()
            w = w if "day" in units else w * PA_S_TO_HPA_DAY
    if u is None or v is None or w is None:
        print("  ERA5: ua/va/wap not all found; ERA5 rows omitted")
        return None
    out = _derive_common(u, v, w, psl, lat, lon)
    m = re.search(r"_(\d{4})\d{2}_(\d{4})\d{2}_climo", Path(path).name)
    out["years"] = f"{m.group(1)}-{m.group(2)}" if m else ""
    return out


def _to_model_grid(era5: dict, lat_m: np.ndarray, lon_m: np.ndarray) -> dict:
    """Interpolate ERA5 sections to model lat / lon for differencing."""
    def interp_rows(arr, x_src, x_dst, periodic=False):
        out = np.empty((arr.shape[0], x_dst.size))
        for k in range(arr.shape[0]):
            if periodic:
                out[k] = np.interp(x_dst % 360, x_src % 360, arr[k], period=360)
            else:
                out[k] = np.interp(x_dst, x_src, arr[k])
        return out
    return dict(
        psi=interp_rows(era5["psi"], era5["lat"], lat_m),
        u_eq=interp_rows(era5["u_eq"], era5["lon"], lon_m, periodic=True),
        w_eq=interp_rows(era5["w_eq"], era5["lon"], lon_m, periodic=True),
    )


# ── Climatology: plotting ─────────────────────────────────────────────────────

def _levels(vmax, n=21):
    return np.linspace(-vmax, vmax, n)


def _section_axes(nrows):
    fig = plt.figure(figsize=(18, 3.6 * nrows + 0.8), layout="constrained")
    gs = fig.add_gridspec(nrows, 6)
    rows = []
    for r in range(nrows):
        slots = [(0, 2), (2, 4), (4, 6)] if r < nrows - 1 else [(1, 3), (3, 5)]
        rows.append([fig.add_subplot(gs[r, a:b]) for a, b in slots])
    return fig, rows


def _format_section(ax, xlabel, xlim, xticks, title):
    ax.set_ylim(1000, PLEVS_HPA.min())
    ax.set_yticks([1000, 850, 700, 500, 300, 200, 100])
    ax.set_xlim(*xlim)
    ax.set_xticks(xticks)
    ax.set_xlabel(xlabel, fontsize=9)
    ax.set_ylabel("hPa", fontsize=9)
    ax.tick_params(labelsize=8)
    ax.set_title(title, fontsize=11)


def _stipple_section(ax, x, p, sig, xstride=4):
    xx, pp = np.meshgrid(x[::xstride], p)
    m = sig[:, ::xstride]
    ax.scatter(xx[m], pp[m], s=2, c="k", marker=".", linewidths=0, zorder=4)


def _arrow_scale(us, ws):
    """Quiver scale (data units per inch) so the 95th-pct arrow is ~0.35 in."""
    mags = [np.hypot(u, -w * OMEGA_ARROW_FACTOR) for u, w in zip(us, ws)]
    mags = np.concatenate([m[np.isfinite(m)] for m in mags]) if mags else np.array([])
    return float(np.percentile(mags, 95) / 0.35) if mags.size else 1.0


def _walker_quiver(ax, lon, u, w, scale):
    step = max(1, int(round(WALKER_ARROW_LON_STRIDE / abs(lon[1] - lon[0]))))
    s = slice(step // 2, None, step)
    ll, pp = np.meshgrid(lon[s], PLEVS_HPA)
    # angles="uv": vector components are screen directions, so +(-omega)
    # (ascent) points up even though the pressure axis is inverted.
    q = ax.quiver(ll, pp, u[:, s], -w[:, s] * OMEGA_ARROW_FACTOR, angles="uv",
                  scale_units="inches", scale=scale, width=0.0022, color="k", zorder=5)
    ref = nice_number(0.35 * scale)
    ax.quiverkey(q, 0.88, 1.02, ref, f"{ref:g}", labelpos="E", coordinates="axes",
                 fontproperties={"size": 7})
    return q


def plot_sections(kind, season, ens, era5_m, era5_years, x, sig_label, out_file, dpi, alpha):
    """kind: 'hadley' (psi vs lat) or 'walker' (omega vs lon with arrows)."""
    walker = kind == "walker"
    key = "w_eq" if walker else "psi"
    means = {e: d[key].mean(0) for e, d in ens.items()}
    umeans = {e: d["u_eq"].mean(0) for e, d in ens.items()} if walker else {}
    have_obs = era5_m is not None
    nrows = 3 if have_obs else 2
    fig, rows = _section_axes(nrows)

    if walker:
        xlabel, xlim, xticks = "longitude (°E)", (0, 360), range(0, 361, 60)
        units = "hPa day$^{-1}$"
        title = (f"Equatorial ({EQ_BAND[0]:g}° to {EQ_BAND[1]:g}°N) ω (shading); "
                 f"arrows (u [m s$^{{-1}}$], −ω×{OMEGA_ARROW_FACTOR:g} [hPa day$^{{-1}}$])")
    else:
        xlabel, xlim, xticks = "latitude", (-90, 90), range(-90, 91, 30)
        units = r"$10^{10}$ kg s$^{-1}$"
        title = "Meridional mass streamfunction ψ (positive = clockwise)"

    def vmax_of(arrays, pct=99):
        vals = np.concatenate([np.abs(a[np.isfinite(a)]) for a in arrays])
        return nice_number(np.percentile(vals, pct)) if vals.size else 1.0

    def panel(ax, data, vmax, cmap, ttl, u=None, w=None, qscale=None, zero_line=False):
        cf = ax.contourf(x, PLEVS_HPA, data, levels=_levels(vmax), cmap=cmap, extend="both")
        if zero_line:
            ax.contour(x, PLEVS_HPA, data, levels=[0], colors="0.3", linewidths=0.7)
        if u is not None:
            _walker_quiver(ax, x, u, w, qscale)
        _format_section(ax, xlabel, xlim, xticks, ttl)
        return cf

    # Row 0: ensemble means
    fmax = vmax_of(means.values())
    qs = _arrow_scale(list(umeans.values()), [means[e] for e in umeans]) if walker else None
    cf = None
    for ax, e in zip(rows[0], ENSEMBLES):
        if e not in means:
            ax.set_visible(False)
            continue
        n = ens[e][key].shape[0]
        cf = panel(ax, means[e], fmax, "RdBu_r", f"{DISPLAY_NAMES[e]} ensemble mean (n={n})",
                   umeans.get(e), means[e], qs, zero_line=not walker)
    if cf is not None:
        fig.colorbar(cf, ax=rows[0], shrink=0.9, pad=0.01, label=units)

    # Row 1: minus ERA5
    if have_obs:
        bias = {e: means[e] - era5_m[key] for e in means}
        ub = {e: umeans[e] - era5_m["u_eq"] for e in umeans}
        bmax = vmax_of(bias.values())
        bcmap, _ = white_centered_cmap(bmax)
        qs = _arrow_scale(list(ub.values()), [bias[e] for e in ub]) if walker else None
        for ax, e in zip(rows[1], ENSEMBLES):
            if e not in bias:
                ax.set_visible(False)
                continue
            cf = panel(ax, bias[e], bmax, bcmap, f"{DISPLAY_NAMES[e]} − ERA5 ({era5_years})",
                       ub.get(e), bias[e], qs)
        fig.colorbar(cf, ax=rows[1], shrink=0.9, pad=0.01, label=f"model − ERA5 ({units})")

    # Last row: ECS variant minus Default, stippled
    diffs = {e: means[e] - means["default"] for e in ("lowECS", "highECS") if e in means}
    ud = {e: umeans[e] - umeans["default"] for e in diffs} if walker else {}
    if diffs:
        dmax = vmax_of(diffs.values())
        dcmap, _ = white_centered_cmap(dmax)
        qs = _arrow_scale(list(ud.values()), [diffs[e] for e in ud]) if walker else None
        for ax, e in zip(rows[-1], ("lowECS", "highECS")):
            if e not in diffs:
                ax.set_visible(False)
                continue
            cf = panel(ax, diffs[e], dmax, dcmap, f"{DISPLAY_NAMES[e]} − Default",
                       ud.get(e), diffs[e], qs)
            if not walker:
                lev = [l for l in _levels(fmax, 11) if l != 0]
                ax.contour(x, PLEVS_HPA, means["default"], levels=lev, colors="0.35",
                           linewidths=0.5)
            else:
                ax.contour(x, PLEVS_HPA, means["default"], levels=[0], colors="0.35",
                           linewidths=0.6)
            p = welch_pvalues(ens[e][key], ens["default"][key])
            _stipple_section(ax, x, PLEVS_HPA, significance_mask(p, alpha, "local"),
                             xstride=4 if walker else 2)
        lab = f"ECS variant − Default ({units})"
        lab += "\ncontours: Default ω = 0" if walker else "\ncontours: Default ψ"
        fig.colorbar(cf, ax=rows[-1], shrink=0.9, pad=0.01, label=lab)

    fig.suptitle(f"{title} — {season}, {PERIOD_LABEL.replace('_', '-')}\n"
                 f"stippling (bottom row): {sig_label}", fontsize=13)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_file, dpi=dpi, bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {out_file}")


def compute_metrics(ens: dict, era5: dict | None) -> dict:
    """{ens: {metric: array(member)}} plus 'era5': {metric: float}."""
    out = {}
    for e, d in ens.items():
        lat = d["lat"]
        rows = [hadley_metrics(d["psi"][i], lat, PLEVS_HPA) for i in range(d["psi"].shape[0])]
        m = {k: np.array([r[k] for r in rows]) for k in rows[0]}
        m["dslp"] = d["dslp"].astype(float)
        m["domega"] = d["domega"].astype(float)
        out[e] = m
    if era5 is not None:
        r = hadley_metrics(era5["psi"], era5["lat"], PLEVS_HPA)
        r["dslp"] = float(era5["dslp"])
        r["domega"] = float(era5["domega"])
        out["era5"] = r
    return out


def write_metrics_csv(metrics: dict, ens: dict, out_csv: Path):
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    keys = list(METRIC_INFO)
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["ensemble", "member"] + keys)
        for e in ens:
            for i, mem in enumerate(ens[e]["members"]):
                w.writerow([e, mem] + [f"{metrics[e][k][i]:.4f}" for k in keys])
        if "era5" in metrics:
            w.writerow(["ERA5", "ERA5"] + [f"{metrics['era5'][k]:.4f}" for k in keys])
    print(f"  wrote {out_csv}")


def plot_metrics(metrics: dict, season: str, out_file: Path, dpi: int):
    keys = list(METRIC_INFO)
    fig, axes = plt.subplots(2, 4, figsize=(17, 8), layout="constrained")
    ens_keys = [e for e in ENSEMBLES if e in metrics]
    rng = np.random.default_rng(0)
    for ax, k in zip(axes.ravel(), keys):
        title, units = METRIC_INFO[k]
        data = [metrics[e][k][np.isfinite(metrics[e][k])] for e in ens_keys]
        bp = ax.boxplot(data, widths=0.55, patch_artist=True, showfliers=False)
        for patch, e in zip(bp["boxes"], ens_keys):
            patch.set_facecolor(ENS_COLORS[e])
            patch.set_alpha(0.45)
        for i, (d, e) in enumerate(zip(data, ens_keys)):
            ax.scatter(i + 1 + rng.uniform(-0.12, 0.12, d.size), d, s=10,
                       color=ENS_COLORS[e], zorder=3)
        ax.set_xticks(range(1, len(ens_keys) + 1), [DISPLAY_NAMES[e] for e in ens_keys])
        if "era5" in metrics and np.isfinite(metrics["era5"][k]):
            ax.axhline(metrics["era5"][k], color="k", ls="--", lw=1.2, label="ERA5")
        # Welch p-value vs Default
        if "default" in metrics:
            for i, e in enumerate(ens_keys):
                if e == "default":
                    continue
                a = metrics[e][k][np.isfinite(metrics[e][k])]
                b = metrics["default"][k][np.isfinite(metrics["default"][k])]
                p = welch_pvalues(a[:, None], b[:, None])[0]
                ax.text(i + 1, 1.0, f"p={p:.2g}", transform=ax.get_xaxis_transform(),
                        ha="center", va="bottom", fontsize=8)
        ax.set_title(title, fontsize=11, pad=14)
        ax.set_ylabel(units)
    if "era5" in metrics:
        axes.ravel()[0].legend(fontsize=8, loc="best")
    axes.ravel()[-1].axis("off")
    axes.ravel()[-1].text(0.0, 0.5,
                          "Boxes/dots: ensemble members\n"
                          "Dashed: ERA5\n"
                          "p: Welch t-test vs Default\n\n"
                          f"EP box: 5°S–5°N, 160°W–80°W\nWP box: 5°S–5°N, 80°E–160°E\n"
                          "Edges/ITCZ: zero crossings of ψ500",
                          fontsize=10, va="center")
    fig.suptitle(f"Hadley and Walker metrics — {season}, {PERIOD_LABEL.replace('_', '-')}",
                 fontsize=13)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_file, dpi=dpi, bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {out_file}")


# ── Trends: monthly PSL time series ───────────────────────────────────────────

_YR_RE = re.compile(r"((?:18|19|20|21)\d{2})(\d{2})[_-]((?:18|19|20|21)\d{2})(\d{2})")


def _files_overlapping(files, y0, y1):
    keep = []
    for f in files:
        m = _YR_RE.search(Path(f).name)
        if m is None:
            keep.append(f)
            continue
        a, b = int(m.group(1)), int(m.group(3))
        if b >= y0 and a <= y1:
            keep.append(f)
    return sorted(keep)


def find_psl_files(member_dir: Path, y0: int, y1: int) -> list[str]:
    base = member_dir / "post/atm/180x360_aave"
    files = glob.glob(str(base / "ts/monthly/*/PSL_*.nc"))
    if not files:
        files = glob.glob(str(base / "cmip_ts/monthly/**/psl_*.nc"), recursive=True)
    return _files_overlapping(files, y0, y1)


def _month_year(ds: xr.Dataset):
    """Year/month of each record, using time_bnds midpoints when available."""
    bname = ds["time"].attrs.get("bounds")
    if bname is None:
        bname = next((b for b in ("time_bnds", "time_bounds", "time_bnd") if b in ds), None)
    if bname and bname in ds:
        b = ds[bname].values
        mids = [b0 + (b1 - b0) / 2 for b0, b1 in b]
    else:
        mids = list(ds["time"].values)
    years = np.array([getattr(t, "year", None) if hasattr(t, "year")
                      else np.datetime64(t, "M").astype(object).year for t in mids])
    months = np.array([getattr(t, "month", None) if hasattr(t, "month")
                       else np.datetime64(t, "M").astype(object).month for t in mids])
    return years, months


def dslp_monthly(files: list[str], y0: int, y1: int):
    """Return (years, months, dSLP hPa) monthly series from PSL files."""
    ys, ms, vals = [], [], []
    for f in files:
        with xr.open_dataset(f, use_cftime=True) as ds:
            name = _first_var(ds, ["PSL", "psl"])
            if name is None:
                continue
            ds = ds.rename({k: v for k, v in {"latitude": "lat", "longitude": "lon"}.items()
                            if k in ds.dims})
            yr, mo = _month_year(ds)
            sel = (yr >= y0 - 1) & (yr <= y1)          # y0-1 for December of DJF
            if not sel.any():
                continue
            da = ds[name].isel(time=np.nonzero(sel)[0])
            if da["lat"][0] > da["lat"][-1]:
                da = da.isel(lat=slice(None, None, -1))
            da = da.sel(lat=slice(-6, 6)).load()
            lat, lon = da["lat"].values, da["lon"].values
            arr = da.values.astype(np.float64)
            for t in range(arr.shape[0]):
                vals.append((box_mean(arr[t], lat, lon, EP_BOX)
                             - box_mean(arr[t], lat, lon, WP_BOX)) / 100.0)
            ys.extend(yr[sel])
            ms.extend(mo[sel])
    ys, ms, vals = np.array(ys), np.array(ms), np.array(vals)
    order = np.lexsort((ms, ys))
    return ys[order], ms[order], vals[order]


def _member_trend_job(args):
    files, y0, y1 = args
    return dslp_monthly(files, y0, y1)


SEASON_MONTHS = {"ANN": list(range(1, 13)), "DJF": [12, 1, 2], "JJA": [6, 7, 8],
                 "MAM": [3, 4, 5], "SON": [9, 10, 11]}


def seasonal_series(years, months, vals, season, y0, y1):
    """Seasonal means per season-year (DJF labelled by its Jan/Feb year)."""
    mlist = SEASON_MONTHS[season]
    syear = years + ((months == 12) & (season == "DJF"))
    out_y, out_v = [], []
    for y in range(y0, y1 + 1):
        m = (syear == y) & np.isin(months, mlist)
        if m.sum() == len(mlist):
            out_y.append(y)
            out_v.append(vals[m].mean())
    return np.array(out_y), np.array(out_v)


def linear_trend(years, vals):
    """OLS slope in units per decade."""
    if years.size < 3:
        return np.nan
    return float(np.polyfit(years, vals, 1)[0] * 10.0)


def load_trend_data(ens: str, y0: int, y1: int, max_members, workers, refresh):
    members, jobs = [], []
    for d in find_members(ENSEMBLES[ens]):
        files = find_psl_files(d, y0, y1)
        if not files:
            print(f"  WARNING: no PSL time series for {d.name}")
            continue
        members.append(d.name)
        jobs.append((files, y0, y1))
    if max_members:
        members, jobs = members[:max_members], jobs[:max_members]
    if not jobs:
        print(f"  ERROR: no PSL time series for {ENSEMBLES[ens]}")
        return None

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache = CACHE_DIR / f"dslp_monthly_{ens}_{y0}_{y1}.npz"
    if cache.exists() and not refresh:
        z = np.load(cache, allow_pickle=True)
        if list(z["members"]) == members:
            print(f"  {DISPLAY_NAMES[ens]}: {len(members)} members dSLP series (cache)")
            return {"members": members, "series": list(z["series"])}
    print(f"  {DISPLAY_NAMES[ens]}: reading PSL for {len(jobs)} members ...", flush=True)
    with ProcessPoolExecutor(max_workers=workers) as pool:
        series = list(pool.map(_member_trend_job, jobs))
    obj = np.empty(len(series), dtype=object)
    for i, ser in enumerate(series):
        obj[i] = ser
    np.savez(cache, members=np.array(members), series=obj)
    return {"members": members, "series": series}


def load_era5_trend(ts_dir: Path, y0: int, y1: int):
    files = _files_overlapping(glob.glob(str(ts_dir / "psl_*.nc")), y0, y1)
    if not files:
        print(f"  ERA5: no psl_*.nc monthly time series in {ts_dir}; trends without ERA5")
        return None
    print(f"  ERA5 psl time series: {[Path(f).name for f in files]}")
    return dslp_monthly(files, y0, y1)


def plot_trends(season, ens_tr, era5_tr, y0, y1, out_dir, dpi):
    fig, (ax_ts, ax_tr) = plt.subplots(1, 2, figsize=(16, 5.5), layout="constrained",
                                       gridspec_kw={"width_ratios": [2.2, 1]})
    trends = {}
    rows_csv = []
    for e, d in ens_tr.items():
        ser = [seasonal_series(*s, season, y0, y1) for s in d["series"]]
        yrs = ser[0][0]
        ok = [s for s in ser if np.array_equal(s[0], yrs)]
        if len(ok) < len(ser):
            print(f"  WARNING: {DISPLAY_NAMES[e]}: {len(ser) - len(ok)} members with "
                  "incomplete years dropped")
        arr = np.stack([s[1] for s in ok])                 # (member, year)
        anom = arr - arr.mean(1, keepdims=True)
        tr = np.array([linear_trend(yrs, a) for a in arr])
        trends[e] = tr
        for mem, t in zip(d["members"], tr):
            rows_csv.append([e, mem, f"{t:.4f}"])
        mu = anom.mean(0)
        lo, hi = np.percentile(anom, [5, 95], axis=0)
        ax_ts.fill_between(yrs, lo, hi, color=ENS_COLORS[e], alpha=0.18, lw=0)
        ax_ts.plot(yrs, mu, color=ENS_COLORS[e], lw=1.8,
                   label=f"{DISPLAY_NAMES[e]} mean (n={arr.shape[0]}), 5–95% range")

    era5_trend = None
    if era5_tr is not None:
        yrs, v = seasonal_series(*era5_tr, season, y0, y1)
        if yrs.size:
            era5_trend = linear_trend(yrs, v)
            ax_ts.plot(yrs, v - v.mean(), color="k", lw=1.6, label="ERA5")
            rows_csv.append(["ERA5", "ERA5", f"{era5_trend:.4f}"])
            if yrs[0] > y0 or yrs[-1] < y1:
                print(f"  NOTE: ERA5 covers {yrs[0]}-{yrs[-1]} only")

    ax_ts.axhline(0, color="0.5", lw=0.6)
    ax_ts.set_xlabel("year")
    ax_ts.set_ylabel("ΔSLP anomaly (hPa)")
    ax_ts.set_title(f"Walker ΔSLP (EP − WP), {season} means")
    ax_ts.legend(fontsize=9, loc="upper left")

    ens_keys = list(trends)
    data = [trends[e][np.isfinite(trends[e])] for e in ens_keys]
    bp = ax_tr.boxplot(data, widths=0.55, patch_artist=True, showfliers=False)
    rng = np.random.default_rng(0)
    for i, (patch, e) in enumerate(zip(bp["boxes"], ens_keys)):
        patch.set_facecolor(ENS_COLORS[e])
        patch.set_alpha(0.45)
        ax_tr.scatter(i + 1 + rng.uniform(-0.12, 0.12, data[i].size), data[i], s=12,
                      color=ENS_COLORS[e], zorder=3)
        if era5_trend is not None and data[i].size:
            frac = np.mean(data[i] >= era5_trend)
            ax_tr.text(i + 1, 1.0, f"{100 * frac:.0f}% ≥ ERA5",
                       transform=ax_tr.get_xaxis_transform(), ha="center", va="bottom",
                       fontsize=8)
    if era5_trend is not None:
        ax_tr.axhline(era5_trend, color="k", ls="--", lw=1.3,
                      label=f"ERA5 = {era5_trend:.2f}")
        ax_tr.legend(fontsize=9, loc="lower right")
    ax_tr.axhline(0, color="0.5", lw=0.6)
    ax_tr.set_xticks(range(1, len(ens_keys) + 1), [DISPLAY_NAMES[e] for e in ens_keys])
    ax_tr.set_ylabel("trend (hPa decade$^{-1}$)")
    ax_tr.set_title(f"ΔSLP trend {y0}–{y1}  (positive = strengthening)", pad=14)

    fig.suptitle(f"Pacific Walker circulation trends — {season}", fontsize=13)
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"walker_dslp_trend_{season}_{y0}_{y1}.png"
    fig.savefig(out, dpi=dpi, bbox_inches="tight")
    plt.close(fig)
    print(f"  wrote {out}")

    out_csv = out_dir / f"walker_dslp_trends_{season}_{y0}_{y1}.csv"
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["ensemble", "member", "dSLP_trend_hPa_per_decade"])
        w.writerows(rows_csv)
    print(f"  wrote {out_csv}")


# ── Main ──────────────────────────────────────────────────────────────────────

def parse_args():
    p = argparse.ArgumentParser(description="Hadley and Walker circulation diagnostics.")
    p.add_argument("--seasons", nargs="+", default=SEASONS)
    p.add_argument("--max-members", type=int, default=None)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--refresh-cache", action="store_true")
    p.add_argument("--cache-dir", type=Path, default=CACHE_DIR)
    p.add_argument("--out-dir", type=Path, default=OUT_DIR)
    p.add_argument("--obs-dir", type=Path, default=OBS_DIR)
    p.add_argument("--era5-ts-dir", type=Path, default=ERA5_TS_DIR)
    p.add_argument("--no-obs", action="store_true")
    p.add_argument("--skip-climo", action="store_true")
    p.add_argument("--skip-trends", action="store_true")
    p.add_argument("--trend-years", nargs=2, type=int, default=list(TREND_YEARS))
    p.add_argument("--alpha", type=float, default=0.05)
    p.add_argument("--dpi", type=int, default=300)
    return p.parse_args()


def main():
    global CACHE_DIR
    args = parse_args()
    CACHE_DIR = args.cache_dir
    sig_label = f"Welch t-test p < {args.alpha:g}"

    if not args.skip_climo:
        for season in args.seasons:
            print(f"\n=== climatology {season} ===")
            ens = {}
            for e in ENSEMBLES:
                d = load_climo(e, season, args.max_members, args.workers, args.refresh_cache)
                if d is not None:
                    ens[e] = d
            if "default" not in ens:
                print("  Default missing; skipping season")
                continue
            lat, lon = ens["default"]["lat"], ens["default"]["lon"]
            era5 = None if args.no_obs else load_era5_climo(season, args.obs_dir)
            era5_m = _to_model_grid(era5, lat, lon) if era5 is not None else None
            years = era5["years"] if era5 is not None else ""

            plot_sections("hadley", season, ens, era5_m, years, lat, sig_label,
                          args.out_dir / f"hadley_psi_{season}_{PERIOD_LABEL}.png",
                          args.dpi, args.alpha)
            plot_sections("walker", season, ens, era5_m, years, lon, sig_label,
                          args.out_dir / f"walker_section_{season}_{PERIOD_LABEL}.png",
                          args.dpi, args.alpha)
            metrics = compute_metrics(ens, era5)
            write_metrics_csv(metrics, ens,
                              args.out_dir / f"metrics_{season}_{PERIOD_LABEL}.csv")
            plot_metrics(metrics, season,
                         args.out_dir / f"hadley_walker_metrics_{season}_{PERIOD_LABEL}.png",
                         args.dpi)

    if not args.skip_trends:
        y0, y1 = args.trend_years
        print(f"\n=== Walker dSLP trends {y0}-{y1} ===")
        ens_tr = {}
        for e in ENSEMBLES:
            d = load_trend_data(e, y0, y1, args.max_members, args.workers, args.refresh_cache)
            if d is not None:
                ens_tr[e] = d
        era5_tr = None if args.no_obs else load_era5_trend(args.era5_ts_dir, y0, y1)
        if ens_tr:
            for season in args.seasons:
                plot_trends(season, ens_tr, era5_tr, y0, y1, args.out_dir, args.dpi)


if __name__ == "__main__":
    main()
