# Source Discovery and Initial Validation

## Data Sources

- EIA Hourly Electric Grid Monitor:
  https://www.eia.gov/electricity/gridmonitor/
- EIA API documentation:
  https://www.eia.gov/opendata/documentation.php
- IEM ASOS historical weather archive:
  https://mesonet.agron.iastate.edu/request/download.phtml
- Planned incremental weather source:
  https://api.weather.gov

IEM is used as the initial historical weather access
provider. Direct NWS integration remains planned.

## Discovery Scope

- Energy respondents: CISO and ERCO.
- Weather stations: LAX and DFW.
- Historical discovery period: July 1-7, 2024.
- Energy frequency: hourly UTC.

## Validated Source Records

| Dataset | Observations |
|---|---:|
| EIA hourly operating data | 1,344 |
| EIA fuel generation | 2,520 |
| LAX weather | 211 |
| DFW weather | 176 |
| Total | 4,251 |

Energy and fuel data had zero duplicate logical records,
zero missing values and zero invalid numeric values
within the discovered sample scopes.

Weather data contained zero duplicate station timestamps.

Missing wind direction and precipitation values were
preserved, along with trace precipitation observations.

These results describe the bounded discovery samples,
not the entire historical source population.

## Forecast Accuracy

| Metric | CISO | ERCO |
|---|---:|---:|
| Matched observations | 168 | 168 |
| MAE (MWh) | 1962.17 | 1247.17 |
| Mean forecast error (MWh) | -295.79 | -415.93 |
| Maximum absolute error (MWh) | 5481 | 4796 |

Results are retrospective comparisons of published
observations and forecasts, not point-in-time backtests.

## Generation Reconciliation

| Metric | CISO | ERCO |
|---|---:|---:|
| Matched hours | 168 | 168 |
| Exact matches | 87 | 34 |
| Nonzero differences | 81 | 134 |
| Maximum absolute difference (MWh) | 2 | 69 |
| Reported generation (MWh) | 4648497 | 10897678 |
| Categorized generation (MWh) | 4648508 | 10897759 |
| Net difference (MWh) | 11 | 81 |

Observed source differences are documented rather
than removed or forced into exact agreement.

## Selected Renewable Generation

| Metric | CISO | ERCO |
|---|---:|---:|
| Reported selected renewable generation (MWh) | 2200043 | 3645975 |
| Reported selected renewable share | 47.33% | 33.46% |

Selected observed categories were solar, wind and hydro.

Geothermal was not separately reported.

## Energy-Weather Integration

| Metric | Result |
|---|---:|
| Energy region-hours | 336 |
| Weather region-hours | 336 |
| Matched region-hours | 334 |
| Unmatched energy hours | 2 |
| Unmatched weather hours | 2 |
| Join coverage | 99.40% |

The source window labels differed at the boundaries.
Canonical hour-ending bounds are now implemented
in the reusable settings module.

## Development Environment

- Python 3.14.4.
- Isolated Python virtual environment.
- Standard-library implementation.
- External data storage.
- TOML-based configuration.
- Private file-based credentials.

## Automated Validation

| Category | Tests passed |
|---|---:|
| Configuration | 6 |
| Storage isolation | 7 |
| Credential security | 7 |
| Total | 20 |

Discovery samples remain outside version control.

No credentials or permanent datasets are included
in repository publications.
