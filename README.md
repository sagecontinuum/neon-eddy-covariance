# neon-eddy-covariance

A Sage plugin that computes eddy-covariance fluxes at a NEON tower every half hour: momentum, sensible heat, latent heat (water vapor) and CO2. It reads the tower's CSAT3B sonic anemometer, LI-7200 gas analyzer and the analyzer's sample-flow controller from the sage-kafka mirror and computes the fluxes with [eddy4py](https://github.com/sagecontinuum/eddy4py), a Python port of NEON's eddy4R. It then publishes them through pywaggle.

## Science

An eddy-covariance flux is the covariance between the vertical wind and what the air carries: heat, water vapor or CO2. At NEON towers the sonic and the gas analyzer are read 20 times a second, about 36,000 readings each per half hour. eddy4py turns each half hour into one value per flux, the way eddy4R does:

- It checks each reading against the instruments' diagnostics and plausible ranges, and despikes it.
- It drops gas-analyzer readings taken while the analyzer is being checked against reference gases, which shows up as a stop in the sample flow.
- It rotates the wind into the mean wind direction, with a double rotation for each half hour.
- It finds how far the gas analyzer lags behind the sonic, and shifts its readings back by that much.
- It forms the covariances and converts them into fluxes, along with stability and NEON's quality flags.

The quality flags combine a stationarity test with an integral-turbulence test: 0 is good, 1 suspect and 2 bad.

What it does not do, by design of eddy4py (see its [README](https://github.com/sagecontinuum/eddy4py#what-this-cannot-do-and-why)):

- **No storage flux.** The CO2 flux is the turbulent flux at the sonic's height (8.9 m at CPER), not net ecosystem exchange.
- **No correction from the daily validation.** The CO2 flux comes from the analyzer's own values, like eddy4R's `fluxCo2Raw`.
- **No spectral corrections.**
- **Double rotation.** Each half hour is rotated on its own, not with NEON's planar fit over several days.

## How the window is chosen

Fluxes are reported for fixed half-hours on the clock (00:00–00:30, 00:30–01:00, … UTC), as NEON reports them. Each run processes the **latest half-hour that has ended**.

Readings reach Kafka in batches, 5 s to 2 min after they're taken. The plugin therefore waits until the half-hour has been over for `--settle-minutes` (5) before reading it. A run that starts later than that reads it right away.

Readings are assigned to the half-hour by when they were taken (`readout_time`). Each read looks 10 minutes past the window's end in Kafka time, to catch late batches.

Scheduled every 30 minutes, each run therefore gets a half-hour of its own, and every half-hour is processed exactly once. Without `--once` the plugin does the same on its own, period after period.

## What it publishes

The table lists the default outputs. Every value is timestamped at its window's end.

eddy4py computes 59 outputs per window. The defaults are the smallest set that lets you use the fluxes and judge whether to trust them:

- **Fluxes:** what the plugin is for. `latent_heat_flux` and `h2o_flux` are the same flux, in energy and in molar units.
- **Mean wind and air:** to interpret the fluxes, e.g. which direction they came from, and to check that the analyzer reads sensibly.
- **Stability:** z/L shows the very stable conditions, often calm nights, when eddy covariance is unreliable.
- **Quality flags:** without them, a bad half-hour looks like a good one.
- **Valid fractions:** they make gaps visible and explain a missing flux.

| Name | Value | Units |
|---|---|---|
| `neon.ec.friction_velocity` | Friction velocity u\* (momentum flux) | m s-1 |
| `neon.ec.sensible_heat_flux` | Sensible heat flux H | W m-2 |
| `neon.ec.latent_heat_flux` | Latent heat flux LE | W m-2 |
| `neon.ec.h2o_flux` | Water vapor flux | mmol m-2 s-1 |
| `neon.ec.co2_flux` | CO2 flux (positive upward, out of the ecosystem) | umol m-2 s-1 |
| `neon.ec.wind_speed` | Mean horizontal wind speed | m s-1 |
| `neon.ec.wind_direction_deg` | Mean wind direction, clockwise from north | degrees |
| `neon.ec.air_temperature` | Mean air temperature | K |
| `neon.ec.air_pressure` | Mean air pressure | Pa |
| `neon.ec.h2o_dry_mole_fraction` | Mean water vapor dry mole fraction | mmol mol-1 |
| `neon.ec.co2_dry_mole_fraction` | Mean CO2 dry mole fraction | umol mol-1 |
| `neon.ec.obukhov_length` | Obukhov length L | m |
| `neon.ec.stability_parameter` | Stability parameter z/L | 1 |
| `neon.ec.turbulent_kinetic_energy` | Turbulent kinetic energy | m2 s-2 |
| `neon.ec.quality_flag_momentum`, `_heat`, `_h2o`, `_co2` | Quality flag of each flux: 0 good, 1 suspect, 2 bad | |
| `neon.ec.valid_fraction` | Share of the expected sonic samples that passed quality control | 1 |
| `neon.ec.h2o_valid_fraction`, `neon.ec.co2_valid_fraction` | The same, for the gas analyzer's H2O and CO2 | 1 |

Every value carries the metadata `window_start`, `window_end` and `window_minutes`, and all but the flags carry their `units`. Flags are integers.

A value that couldn't be computed for a window isn't published, and the log names it. For example:

- When the gas analyzer is down, the gas fluxes are left out, and the sensible heat flux is really a buoyancy flux (`h2o_valid_fraction` is then below 0.5).
- When fewer than half the expected sonic samples pass quality control, only `valid_fraction` is published.

The other outputs are steps on the way to the fluxes, or diagnostics: variances, stress components, time lags and the tests behind the flags. To publish them, list eddy4py's names with `--outputs`, or give `--outputs all` for all 59. The names are the columns described in eddy4py's [README](https://github.com/sagecontinuum/eddy4py#what-it-computes).

## Arguments

| Argument | Default | Meaning |
|---|---|---|
| `--kafka` | `localhost:9094` (or `MIRROR_BOOTSTRAP`) | The mirror's reader address; no login is needed |
| `--registry-url` | `https://schemaregistry.cper.eng.neoninternal.org` (or `SCHEMA_REGISTRY_URL`) | Schema registry that decodes the Avro readings |
| `--registry-ip` | none (or `SCHEMA_REGISTRY_IP`) | IP to use for the registry's name if it doesn't resolve |
| `--sonic-source`, `--irga-source`, `--flow-source` | the busiest source | Which source to use if a topic carries several |
| `--site` | `CPER` (or `NEON_SITE`) | NEON site whose heights, latitude, sonic direction and pressure are looked up in NEON's locations API |
| `--height`, `--latitude`, `--sonic-azimuth`, `--displacement`, `--pressure` | NEON's values | Replace a looked-up value; with `--site ""`, give the first three (and preferably all five) by hand |
| `--window-minutes` | `30` | Averaging period; must divide a day evenly |
| `--settle-minutes` | `5` | How long after a period ends to wait for late readings |
| `--once` | off | Process the latest period and exit, for runs started by a schedule |
| `--sonic-only` | off | Ignore the gas analyzer: momentum and buoyancy flux only |
| `--lag-co2`, `--lag-h2o` | searched each window | Fixed gas-analyzer lag behind the sonic, in seconds |
| `--prefix` | `neon.ec` | Start of the published names |
| `--outputs` | the 21 above | Comma-separated eddy4py outputs to publish, or `all` |

The site lookup takes about 35 requests and 8 s per run, and needs internet access. To run without it, give `--site ""` and every site value by hand. For CPER that is `--height 8.91 --latitude 40.815538 --sonic-azimuth 270 --displacement 0.2 --pressure 82970`.

## Running it

A run reads about 40 minutes of three 20 Hz topics.

**On a Sage node (without publishing)**, with the mirror on the same machine. `--network host` lets `localhost:9094` reach it:

```bash
docker build -t neon-eddy-covariance .
mkdir test-run
docker run -e PYWAGGLE_LOG_DIR=/tmp/test-run -v ./test-run:/tmp/test-run --rm --network host \
  neon-eddy-covariance --once --site CPER --registry-ip 10.110.51.11 --displacement 0.4
```

**On a Sage node (with pluginctl):**

```bash
pluginctl build .
pluginctl run -n neon-eddy-covariance-test 192.168.70.129:5000/local/neon-eddy-covariance:latest -- \
  --once --site CPER --kafka neon-kafka-mirror.default.svc.cluster.local:9094 --registry-ip 10.110.51.11 \
  --displacement 0.4

pluginctl run -n neon-eddy-covariance-test registry.sagecontinuum.org/iperezx/neon-eddy-covariance:0.1.1 -- \
  --once --site CPER --kafka neon-kafka-mirror.default.svc.cluster.local:9094 --registry-ip 10.110.51.11 \
  --displacement 0.4
```

**On a schedule:** `job-H01B.yaml` runs it on H01B every 30 minutes, reading the mirror through its in-cluster service.

**Elsewhere, through an SSH tunnel** that forwards local ports 9094 and 8443 to the mirror and the registry. It needs Python 3.11 or newer:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
PYWAGGLE_LOG_DIR=test-run .venv/bin/python main.py --once \
  --registry-url https://schemaregistry.cper.eng.neoninternal.org:8443 \
  --registry-ip 127.0.0.1 \
  --displacement 0.4
```

When Kafka, the schema registry or NEON's locations API can't be reached, the plugin logs why and exits with status 1, so that Sage reports the run as failed. It also exits with status 1 when a window had no sonic readings, when processing it failed, or when the node's message broker didn't take its values within 30 s.

## Files

| File | Contents |
|---|---|
| `main.py` | Arguments, the connection to the mirror, the half-hourly cycle and publishing |
| `window.py` | Which period to process and what to publish from it: plain functions, independent of Kafka and Sage |
| `requirements.txt` | pywaggle, and eddy4py pinned to a release on GitHub (it brings neon_sage_edge) |
| `Dockerfile`, `sage.yaml` | From the Sage app template; `sage.yaml` holds the app's metadata for the Sage portal |
| `job-H01B.yaml` | The scheduled job on node H01B |
