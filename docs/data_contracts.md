# EnergyGrid Data Contracts

## EIA Hourly Operating Data

Source: Form EIA-930

API route:
electricity/rto/region-data

| Source field | Normalized field | Meaning |
|---|---|---|
| period | hour_ending_utc | Operating hour end timestamp |
| respondent | region_code | Balancing authority or region |
| respondent-name | region_name | Reported region description |
| type | metric_code | Energy measurement category |
| type-name | metric_name | Reported metric description |
| value | value_mwh | Energy measurement |
| value-units | source_unit | Original measurement unit |

Logical observation key:

    hour_ending_utc + region_code + metric_code

Supported metric codes:

- D: Observed demand.
- DF: Day-ahead demand forecast.
- NG: Net generation.
- TI: Total interchange.

Source revisions must remain distinguishable from
duplicate deliveries of an identical observation.

## EIA Generation by Energy Source

API route:
electricity/rto/fuel-type-data

| Source field | Normalized field |
|---|---|
| period | hour_ending_utc |
| respondent | region_code |
| respondent-name | region_name |
| fueltype | fuel_code |
| type-name | fuel_name |
| value | generation_mwh |
| value-units | source_unit |

Logical observation key:

    hour_ending_utc + region_code + fuel_code

Fuel codes are preserved independently of their
source descriptions.

Equivalent descriptions require controlled mapping.

Balances and generation categories can contain signed
values. A universal nonnegative rule is inappropriate.

Aggregated regions must not be combined with overlapping
balancing authorities without explicit reconciliation.

## Historical Weather Observations

Access provider: Iowa Environmental Mesonet ASOS archive.

| Source field | Normalized field | Normalized unit |
|---|---|---|
| station | station_code | Identifier |
| valid | observation_timestamp_utc | UTC |
| lat | latitude | Degrees |
| lon | longitude | Degrees |
| tmpf | temperature_c | Celsius |
| dwpf | dew_point_c | Celsius |
| relh | relative_humidity_pct | Percent |
| sknt | wind_speed_ms | Meters per second |
| drct | wind_direction_deg | Degrees |
| p01i | precipitation_mm | Millimeters |

Candidate logical key:

    station_code + observation_timestamp_utc

Identical duplicate observations may be deduplicated.

Conflicting observations must be preserved for
investigation or resolved through a documented policy.

Missing sensor values remain null.

Trace precipitation is retained as a distinct flag
rather than silently converted to zero.

Precipitation measurement intervals must be considered
before accumulation. Wind direction requires circular
rather than ordinary arithmetic averaging.

## Weather Unit Conversion

- Celsius = (Fahrenheit - 32) * 5 / 9.
- Meters per second = knots * 1852 / 3600.
- Millimeters = inches * 25.4.

Original units and source values remain available
for lineage and verification.

## Regional Weather Mapping

| Station | Analytical region | Mapping type |
|---|---|---|
| LAX | CISO | Geographic proxy |
| DFW | ERCO | Geographic proxy |

Station observations do not represent complete
balancing authority weather coverage.

## Temporal Alignment

Energy records use UTC hour-ending timestamps.

Weather observations are assigned to left-closed,
right-open hourly intervals.

An observation between 00:00 inclusive and
01:00 exclusive is assigned to hour ending 01:00.

For the canonical calendar window July 1 through
July 7, 2024:

- Weather start inclusive: 2024-07-01 00:00 UTC.
- Weather end exclusive: 2024-07-08 00:00 UTC.
- Energy start hour ending: 2024-07-01T01.
- Energy end hour ending: 2024-07-08T00.

The initial discovery samples used different boundary
labels, resulting in two unmatched region-hours on
each side of the energy-weather join.

## Data Quality Rules

Critical validation categories include:

- Required schema fields.
- Valid source timestamps.
- Supported measurement units.
- Valid numeric values.
- Logical observation uniqueness.
- Expected source scope.
- Credential protection.
- Storage path containment.
- Source file integrity.

Completeness and reconciliation are measured explicitly.

Missing values are not automatically considered zero.

Source-specific quality thresholds will be determined
using measured data and documented business requirements.

## Publication and Revision Metadata

Pipeline publications should include:

- Source identifier.
- Request scope.
- Retrieval timestamp in UTC.
- Content checksum.
- Record count.
- Schema version.
- Logical observation identifier.
- Revision or content identifier.

Source-provided forecast issue times and revision
timestamps must not be invented when unavailable.

Raw publication metadata must exclude API credentials.

## Analytical KPI Contracts

Forecast error is defined as observed demand minus forecast.

MAE is the mean absolute value of forecast errors over
matched observations.

Reported selected renewable generation share uses
available reported SUN, WND, WAT and GEO generation
divided by reported total net generation.

Unreported energy categories remain explicitly identified.

The selected renewable share is not necessarily the
complete renewable generation share.
