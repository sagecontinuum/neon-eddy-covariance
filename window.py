"""Which averaging period to process, and what to publish from eddy4py's results for it.

Pure functions, independent of Kafka and Sage, so each step can be checked on its
own with a small hand-made table.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple, Union

import numpy as np
import pandas as pd
from eddy4py.pipeline import STATIONARITY_VARIABLES, FluxResult

#: Published unless --outputs says otherwise: the fluxes, the air they were measured
#: in, stability, quality flags and data coverage. The names are eddy4py's columns.
DEFAULT_OUTPUTS: Tuple[str, ...] = (
    "friction_velocity",
    "sensible_heat_flux",
    "latent_heat_flux",
    "h2o_flux",
    "co2_flux",
    "wind_speed",
    "wind_direction_deg",
    "air_temperature",
    "air_pressure",
    "h2o_dry_mole_fraction",
    "co2_dry_mole_fraction",
    "obukhov_length",
    "stability_parameter",
    "turbulent_kinetic_energy",
    "quality_flag_momentum",
    "quality_flag_heat",
    "quality_flag_h2o",
    "quality_flag_co2",
    "valid_fraction",
    "h2o_valid_fraction",
    "co2_valid_fraction",
)

#: Units of eddy4py's outputs, published as each value's "units" metadata ("1": dimensionless).
#: Flags (0 good, 1 suspect, 2 bad), the sample count and humidity_corrected have none.
UNITS: Dict[str, str] = {
    "valid_fraction": "1",
    "h2o_valid_fraction": "1",
    "co2_valid_fraction": "1",
    "wind_speed": "m s-1",
    "wind_direction_deg": "degrees",
    "sonic_temperature": "K",
    "air_temperature": "K",
    "air_pressure": "Pa",
    "h2o_dry_mole_fraction": "mmol mol-1",
    "co2_dry_mole_fraction": "umol mol-1",
    "dry_air_molar_density": "mol m-3",
    "friction_velocity": "m s-1",
    "stress_along_wind": "m2 s-2",
    "stress_cross_wind": "m2 s-2",
    "std_u": "m s-1",
    "std_v": "m s-1",
    "std_w": "m s-1",
    "std_temperature": "K",
    "turbulent_kinetic_energy": "m2 s-2",
    "correlation_along_wind": "1",
    "buoyancy_flux": "K m s-1",
    "potential_buoyancy_flux": "K m s-1",
    "kinematic_heat_flux": "K m s-1",
    "sensible_heat_flux": "W m-2",
    "latent_heat_flux": "W m-2",
    "h2o_flux": "mmol m-2 s-1",
    "co2_flux": "umol m-2 s-1",
    "time_lag_h2o_s": "s",
    "time_lag_co2_s": "s",
    "time_lag_humidity_s": "s",
    "lag_correlation_h2o": "1",
    "lag_correlation_co2": "1",
    "lag_correlation_humidity": "1",
    "obukhov_length": "m",
    "stability_parameter": "1",
    "temperature_scale": "K",
    "roughness_length": "m",
    "turbulence_intensity": "1",
    **{f"stationarity_indicator_{name}": "1" for name in STATIONARITY_VARIABLES},
}

#: Outputs published as ints: flags, the sample count and humidity_corrected (0 or 1).
INTEGER_OUTPUTS = ("quality_flag_", "stationarity_flag_", "itc_flag_", "n_samples", "humidity_corrected")

#: The column each sensor fills in eddy4py's input, for reporting coverage.
SENSOR_COLUMNS = {"sonic": "u_wind", "gas analyser": "h2o_dry_mole_fraction", "sample flow": "sample_flow"}


@dataclass(frozen=True)
class Measurement:
    name: str
    value: Union[int, float]
    meta: Dict[str, str]


def latest_window(now: pd.Timestamp, minutes: float) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """The latest averaging period that has ended by `now`: [start, end). Periods are aligned
    to the clock, as NEON's are: 00:00-00:30, 00:30-01:00, ... UTC for 30 minutes."""
    period = pd.Timedelta(minutes=minutes)
    end = now.floor(period)
    return end - period, end


def eddy4py_outputs() -> List[str]:
    """Every column of eddy4py's process() results, in its order."""
    names = list(FluxResult().to_row())  # the stationarity indicators are only filled per window
    return names + [f"stationarity_indicator_{name}" for name in STATIONARITY_VARIABLES]


def choose_outputs(text: str) -> List[str]:
    """The outputs named in `text`, comma-separated, or all of them for "all"."""
    if text.strip() == "all":
        return eddy4py_outputs()
    names = [name.strip() for name in text.split(",") if name.strip()]
    if not names:
        raise ValueError("name at least one output")
    unknown = [name for name in names if name not in eddy4py_outputs()]
    if unknown:
        raise ValueError(f"not eddy4py outputs: {', '.join(unknown)}")
    return names


def valid_prefix(prefix: str) -> bool:
    """Sage measurement names are lowercase words of [a-z0-9_] joined by dots."""
    return re.fullmatch(r"[a-z0-9_]+(\.[a-z0-9_]+)*", prefix) is not None


def sage_value(value: object, integer: bool = False) -> Optional[Union[int, float]]:
    """`value` as a plain int or float, which pywaggle needs, or None when it is missing.
    Counts, flags (with `integer`) and true/false come out as ints."""
    if value is None:
        return None
    if isinstance(value, (bool, np.bool_, int, np.integer)):
        return int(value)
    number = float(value)
    if not math.isfinite(number):
        return None
    return int(number) if integer else number


def measurements(row: Mapping[str, object], outputs: Sequence[str], prefix: str,
                 meta: Mapping[str, str]) -> Tuple[List[Measurement], List[str]]:
    """The values to publish from one window's results, named `<prefix>.<output>`, and the
    outputs left out because the window had no value for them."""
    published, missing = [], []
    for output in outputs:
        value = sage_value(row.get(output), integer=output.startswith(INTEGER_OUTPUTS))
        if value is None:
            missing.append(output)
            continue
        units = {"units": UNITS[output]} if output in UNITS else {}
        published.append(Measurement(f"{prefix}.{output}", value, {**meta, **units}))
    return published, missing


def sensor_coverage(data: pd.DataFrame) -> Dict[str, float]:
    """For each sensor in eddy4py's input, the share of the window's sample times it has a
    reading for. Sensors that were not read are left out."""
    return {sensor: float(data[column].notna().mean()) if len(data) else 0.0
            for sensor, column in SENSOR_COLUMNS.items() if column in data}


def unchecked_gas_fraction(data: pd.DataFrame) -> float:
    """Share of sample times with gas-analyser data but no sample-flow reading. eddy4py drops
    such samples after a second without flow, since a validation can't be ruled out there."""
    if not {"h2o_dry_mole_fraction", "sample_flow"} <= set(data.columns) or not len(data):
        return 0.0
    return float((data["h2o_dry_mole_fraction"].notna() & data["sample_flow"].isna()).mean())
