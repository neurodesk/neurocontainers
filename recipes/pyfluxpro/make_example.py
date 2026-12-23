"""Write a synthetic flux-tower year and matching PyFluxPro control files."""

import argparse
from pathlib import Path

import numpy
import pandas

VARIABLES = {
    "Fco2": ("CO2 flux", "umol/m^2/s", -60, 60),
    "Fe": ("Latent heat flux", "W/m^2", -200, 800),
    "Fh": ("Sensible heat flux", "W/m^2", -200, 800),
    "Fsd": ("Down-welling shortwave radiation", "W/m^2", -10, 1400),
    "Ta": ("Air temperature", "degC", -10, 50),
    "RH": ("Relative humidity", "percent", 0, 100),
    "VPD": ("Vapour pressure deficit", "kPa", 0, 10),
    "AH": ("Absolute humidity", "g/m^3", 0, 40),
    "ps": ("Surface air pressure", "kPa", 80, 110),
    "Ws": ("Wind speed", "m/s", 0, 30),
    "ustar": ("Friction velocity", "m/s", 0, 3),
}
FLUXES = ("Fco2", "Fe", "Fh")
INSTRUMENTS = {"Fco2": "CSAT3,Li-7500A", "Fe": "CSAT3,Li-7500A", "Fh": "CSAT3", "ustar": "CSAT3"}
USTAR_THRESHOLD = 0.2


def make_tower_data(year: int) -> pandas.DataFrame:
    """Return half-hourly data with known gaps, spikes and a u* threshold."""
    rng = numpy.random.default_rng(20250101)
    when = pandas.date_range(f"{year}-01-01 00:30", f"{year + 1}-01-01 00:00", freq="30min")
    n = len(when)
    day = when.day_of_year.to_numpy()
    hour = when.hour.to_numpy() + when.minute.to_numpy() / 60
    season = numpy.cos(2 * numpy.pi * (day - 15) / 365)
    cloud = numpy.repeat(rng.uniform(0.4, 1.0, n // 48 + 1), 48)[:n]
    fsd = numpy.maximum(0, numpy.sin(numpy.pi * (hour - 6) / 12)) * (750 + 250 * season) * cloud
    ta = 17 + 7 * season + 6 * numpy.sin(numpy.pi * (hour - 9) / 12) + rng.normal(0, 1, n)
    rh = numpy.clip(70 - 1.8 * (ta - 17) + rng.normal(0, 5, n), 10, 99)
    es = 0.6106 * numpy.exp(17.27 * ta / (ta + 237.3))
    ws = numpy.clip(rng.gamma(2.2, 1.0, n) + fsd / 500, 0.1, 15)
    ustar = numpy.clip(0.12 * ws + rng.normal(0, 0.02, n), 0.01, 2)
    respiration = 2.5 * numpy.exp(308.56 * (1 / 56.02 - 1 / (ta + 46.02)))
    mixing = numpy.minimum(1, ustar / USTAR_THRESHOLD)
    uptake = 0.03 * fsd * 18 / (0.03 * fsd + 18)
    data = pandas.DataFrame(
        {
            "Fco2": respiration * mixing - uptake + rng.normal(0, 0.4, n),
            "Fe": 0.35 * fsd + rng.normal(0, 8, n),
            "Fh": 0.30 * fsd - 15 + rng.normal(0, 8, n),
            "Fsd": fsd,
            "Ta": ta,
            "RH": rh,
            "VPD": es * (1 - rh / 100),
            "AH": 2165 * es * rh / 100 / (ta + 273.15),
            "ps": 100 + rng.normal(0, 0.3, n),
            "Ws": ws,
            "ustar": ustar,
        },
        index=pandas.Index(when.strftime("%Y-%m-%d %H:%M"), name="DateTime"),
    )
    for label in FLUXES:
        data.loc[data.index[rng.random(n) < 0.10], label] = numpy.nan
        start = int(rng.integers(2000, n - 2000))
        data.iloc[start : start + 96, data.columns.get_loc(label)] = numpy.nan
        spikes = rng.choice(n, 20, replace=False)
        data.iloc[spikes, data.columns.get_loc(label)] = 5000.0
    # Spreadsheets leave text like this in exported data.
    data["ps"] = data["ps"].round(5).astype(object)
    data.iloc[100, data.columns.get_loc("ps")] = "#DIV/0!"
    return data


def level_1() -> str:
    lines = """level = L1
[Files]
    file_path = {out}/
    in_filename = tower.csv
    in_headerrow = 1
    in_firstdatarow = 2
    out_filename = Example_L1.nc
[Global]
    site_name = Example
    latitude = -34.0
    longitude = 140.6
    altitude = 60m
    canopy_height = 3m
    tower_height = 10m
    time_step = 30
    title = Synthetic flux tower data
[Variables]
"""
    for label, (long_name, units, _, _) in VARIABLES.items():
        lines += f"""    [[{label}]]
        [[[Attr]]]
            height = 10m
            instrument = {INSTRUMENTS.get(label, "Synthetic")}
            long_name = {long_name}
            statistic_type = average
            units = {units}
        [[[csv]]]
            name = {label}
"""
    return lines


def level_2() -> str:
    lines = """level = L2
[Files]
    file_path = {out}/
    in_filename = Example_L1.nc
    out_filename = Example_L2.nc
    plot_path = {out}/plots/
[Options]
    irga_type = Li-7500A
    sonic_type = CSAT3
    SONIC_Check = No
    IRGA_Check = No
[Variables]
"""
    for label, (_, _, lower, upper) in VARIABLES.items():
        lines += f"""    [[{label}]]
        [[[RangeCheck]]]
            lower = {lower}
            upper = {upper}
"""
    return lines


def ustar_threshold() -> str:
    names = {
        "NEE": "Fco2",
        "VPD": "VPD",
        "USTAR": "ustar",
        "TA": "Ta",
        "SW_IN": "Fsd",
        "H": "Fh",
        "LE": "Fe",
    }
    lines = """level = mpt
[Files]
    file_path = {out}/
    in_filename = Example_L2.nc
    out_filename = Example_L2_MPT.xlsx
[Options]
    hourly = No
[Variables]
"""
    return lines + "".join(f"    [[{k}]]\n        name = {v}\n" for k, v in names.items())


def level_5(method: str) -> str:
    fill = {
        "MDS": "drivers = Fsd,Ta,VPD\n                tolerances = (20,50),2.5,0.5",
        "SOLO": "drivers = Fsd,Ta,VPD",
    }[method]
    lines = f"""level = L5
[Files]
    file_path = {{out}}/
    in_filename = Example_L2.nc
    out_filename = Example_L5_{method}.nc
    plot_path = {{out}}/plots/
[Options]
    MaxGapInterpolate = 0
    FilterList = Fco2
    TurbulenceFilter = ustar
    DayNightFilter = Fsd
    AcceptDayTimes = Yes
    call_mode = batch
    show_plots = No
[ustar_threshold]
    0 = {{year}}-01-01 00:30,{{next_year}}-01-01 00:00,{USTAR_THRESHOLD}
[Fluxes]
"""
    for label in FLUXES:
        lines += f"""    [[{label}]]
        [[[MergeSeries]]]
            source = {label},{label}_{method}
        [[[GapFillUsing{method}]]]
            [[[[{label}_{method}]]]]
                {fill}
"""
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="writable output directory")
    parser.add_argument("--year", type=int, default=2023)
    args = parser.parse_args()
    out = args.directory.resolve()
    (out / "plots").mkdir(parents=True, exist_ok=True)
    make_tower_data(args.year).to_csv(out / "tower.csv", na_rep="NAN", float_format="%.5f")
    controls = {
        "L1.txt": level_1(),
        "L2.txt": level_2(),
        "MPT.txt": ustar_threshold(),
        "L5_MDS.txt": level_5("MDS"),
        "L5_SOLO.txt": level_5("SOLO"),
    }
    for name, text in controls.items():
        text = text.replace("{out}", str(out)).replace("{year}", str(args.year))
        (out / name).write_text(text.replace("{next_year}", str(args.year + 1)))
    (out / "batch.txt").write_text(
        "level = batch\n[Options]\n    levels = L1,L2,mpt,L5\n[Levels]\n"
        f"    [[L1]]\n        0 = {out}/L1.txt\n"
        f"    [[L2]]\n        0 = {out}/L2.txt\n"
        f"    [[mpt]]\n        0 = {out}/MPT.txt\n"
        f"    [[L5]]\n        0 = {out}/L5_MDS.txt\n        1 = {out}/L5_SOLO.txt\n"
    )
    print(out / "batch.txt")


if __name__ == "__main__":
    main()
