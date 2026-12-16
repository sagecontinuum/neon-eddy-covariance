# NEON Eddy-Covariance Fluxes

Computes the half-hourly exchange of momentum, heat, water vapor and CO2 between the land surface and the atmosphere at a NEON tower. The fluxes come from the tower's sonic anemometer and gas analyzer, read from the site's Kafka mirror.

# Science

Eddy covariance is the standard way to measure how energy, water and carbon move between an ecosystem and the air above it. Turbulent eddies carry air up and down past the tower. When rising air carries more heat, water vapor or CO2 than sinking air, there is a net flux, and it equals the covariance between the vertical wind and the quantity carried. NEON measures these fluxes at its terrestrial sites with a Campbell Scientific CSAT3B sonic anemometer and a LI-COR LI-7200 enclosed-path gas analyzer, both read 20 times a second.

This plugin computes the fluxes at the edge, every half hour, with [eddy4py](https://github.com/sagecontinuum/eddy4py), a Python port of the turbulence workflow of NEON's eddy4R. On NEON's reference day, eddy4py reproduces eddy4R's fluxes to rounding error in every half-hour where the two see the same samples. For each half hour it:

- Checks every reading against the instruments' diagnostics and plausible ranges, and despikes it (Brock, 1986).
- Drops gas-analyzer readings taken while the analyzer is checked against reference gases.
- Rotates the wind into the mean wind direction.
- Corrects for the gas analyzer's time lag behind the sonic.
- Forms the covariances and converts them into fluxes. The sonic temperature is corrected for humidity (Schotanus et al., 1983), and the gas fluxes use dry mole fractions, so no density (WPL) correction is needed.
- Computes the Obukhov length, and NEON's quality flags from stationarity and integral-turbulence tests (Foken and Wichura, 1996).

The CO2 flux is the turbulent flux at the sonic's height. It doesn't include the change in CO2 stored below the sonic, so it isn't net ecosystem exchange, and it isn't corrected with the analyzer's daily validation. NEON's own processed fluxes, which include both, are published later in its bundled eddy-covariance product (DP4.00200.001).

# How it works

Every half hour, the plugin reads the latest half-hour of sonic, gas-analyzer and sample-flow readings from the site's Kafka mirror. It decodes them through the schema registry with the [neon_sage_edge](https://github.com/sagecontinuum/neon_sage_edge) client. Half-hours are aligned to the clock, as NEON's are. Each one is processed once, 5 minutes after it ends, so readings that reach Kafka late are included. The tower's measurement height, latitude, sonic orientation and typical pressure come from NEON's public locations API.

# Ontology

| Name | Description | Unit |
|---|---|---|
| `neon.ec.friction_velocity` | Friction velocity u\* (momentum flux) | m s-1 |
| `neon.ec.sensible_heat_flux` | Sensible heat flux H | W m-2 |
| `neon.ec.latent_heat_flux` | Latent heat flux LE | W m-2 |
| `neon.ec.h2o_flux` | Water vapor flux | mmol m-2 s-1 |
| `neon.ec.co2_flux` | CO2 flux, positive upward | umol m-2 s-1 |
| `neon.ec.wind_speed` | Mean horizontal wind speed | m s-1 |
| `neon.ec.wind_direction_deg` | Mean wind direction, clockwise from north | degrees |
| `neon.ec.air_temperature` | Mean air temperature | K |
| `neon.ec.air_pressure` | Mean air pressure | Pa |
| `neon.ec.h2o_dry_mole_fraction` | Mean water vapor dry mole fraction | mmol mol-1 |
| `neon.ec.co2_dry_mole_fraction` | Mean CO2 dry mole fraction | umol mol-1 |
| `neon.ec.obukhov_length` | Obukhov length L | m |
| `neon.ec.stability_parameter` | Stability parameter z/L | 1 |
| `neon.ec.turbulent_kinetic_energy` | Turbulent kinetic energy | m2 s-2 |
| `neon.ec.quality_flag_momentum` | Quality flag of the momentum flux: 0 good, 1 suspect, 2 bad | |
| `neon.ec.quality_flag_heat` | Quality flag of the sensible heat flux | |
| `neon.ec.quality_flag_h2o` | Quality flag of the water vapor and latent heat fluxes | |
| `neon.ec.quality_flag_co2` | Quality flag of the CO2 flux | |
| `neon.ec.valid_fraction` | Share of the expected sonic samples that passed quality control | 1 |
| `neon.ec.h2o_valid_fraction` | The same, for the gas analyzer's water vapor | 1 |
| `neon.ec.co2_valid_fraction` | The same, for the gas analyzer's CO2 | 1 |

Each value is timestamped at the end of its half-hour. It carries the metadata `window_start`, `window_end` and `window_minutes`, and all values but the quality flags carry their `units`. A value that couldn't be computed for a half-hour, e.g. while the gas analyzer was down, isn't published.

# References

- Metzger, S., et al. (2017). eddy4R 0.2.0: a DevOps model for community-extensible processing and analysis of eddy-covariance data. Geosci. Model Dev. 10, 3189–3206.
- Foken, T., Wichura, B. (1996). Tools for quality assessment of surface-based flux measurements. Agric. For. Meteorol. 78, 83–105.
- Schotanus, P., Nieuwstadt, F. T. M., de Bruin, H. A. R. (1983). Temperature measurement with a sonic anemometer and its application to heat and moisture fluxes. Boundary-Layer Meteorol. 26, 81–93.
- Brock, F. V. (1986). A nonlinear filter to remove impulse noise from meteorological data. J. Atmos. Oceanic Technol. 3, 51–58.
- eddy4py: https://github.com/sagecontinuum/eddy4py
- eddy4R: https://github.com/NEONScience/eddy4R
- neon_sage_edge: https://github.com/sagecontinuum/neon_sage_edge
