# EnergyGrid Column Glossary

{% docs col_absolute_forecast_error_mw %}

Absolute magnitude of the electricity demand forecast error in megawatts.

{% enddocs %}

{% docs col_absolute_percentage_error_pct %}

Absolute forecast error expressed as a percentage of eligible actual demand.

{% enddocs %}

{% docs col_audited_at %}

Timestamp at which the ingestion reconciliation audit was recorded.

{% enddocs %}

{% docs col_avg_demand_mw %}

Average valid reported electricity demand in megawatts.

{% enddocs %}

{% docs col_avg_dew_point_c %}

Average valid dew point temperature in degrees Celsius.

{% enddocs %}

{% docs col_avg_relative_humidity_pct %}

Average valid relative humidity expressed as a percentage.

{% enddocs %}

{% docs col_avg_reported_generation_mw %}

Average numeric reported electricity generation in megawatts.

{% enddocs %}

{% docs col_avg_temperature_c %}

Average valid observed air temperature in degrees Celsius.

{% enddocs %}

{% docs col_avg_wind_speed_mps %}

Average valid wind speed in meters per second.

{% enddocs %}

{% docs col_balancing_authority %}

Source identifier of the electricity grid balancing authority.

{% enddocs %}

{% docs col_balancing_authority_key %}

Deterministic surrogate key identifying a balancing authority.

{% enddocs %}

{% docs col_calendar_date %}

UTC calendar date associated with the start of the hour.

{% enddocs %}

{% docs col_calendar_month %}

Calendar month number from 1 through 12.

{% enddocs %}

{% docs col_calendar_quarter %}

Calendar quarter number from 1 through 4.

{% enddocs %}

{% docs col_calendar_year %}

Calendar year associated with the UTC hour.

{% enddocs %}

{% docs col_content_mismatched_records %}

Number of records whose contents failed reconciliation against the expected source payload.

{% enddocs %}

{% docs col_content_validation_log_sha256 %}

SHA-256 digest identifying the content validation log.

{% enddocs %}

{% docs col_daily_demand_range_mw %}

Difference between maximum and minimum valid daily electricity demand in megawatts.

{% enddocs %}

{% docs col_dataset %}

Identifier of the source dataset represented by the record.

{% enddocs %}

{% docs col_day_name %}

Day-of-week label associated with the UTC calendar date.

{% enddocs %}

{% docs col_day_of_month %}

Day number within the calendar month.

{% enddocs %}

{% docs col_dbt_scd_id %}

dbt-generated identifier of an individual snapshot record version.

{% enddocs %}

{% docs col_dbt_updated_at %}

Timestamp maintained by dbt for the snapshot record version.

{% enddocs %}

{% docs col_dbt_valid_from %}

Start of the validity interval for the snapshot record version.

{% enddocs %}

{% docs col_dbt_valid_to %}

End of the snapshot validity interval; null identifies a current version.

{% enddocs %}

{% docs col_demand_24h_ago_mw %}

Reported electricity demand associated with the corresponding hour 24 hours earlier.

{% enddocs %}

{% docs col_demand_change_1h_mw %}

Change in electricity demand relative to the preceding eligible hour, in megawatts.

{% enddocs %}

{% docs col_demand_change_24h_mw %}

Change in electricity demand relative to the corresponding hour 24 hours earlier.

{% enddocs %}

{% docs col_demand_coverage_pct %}

Percentage of expected hours containing valid electricity demand observations.

{% enddocs %}

{% docs col_demand_forecast_mw %}

Reported forecast electricity demand in megawatts.

{% enddocs %}

{% docs col_demand_mw %}

Reported actual electricity demand in megawatts; source anomalies may be present.

{% enddocs %}

{% docs col_elapsed_hours %}

Elapsed time in hours between the current and previous observed records.

{% enddocs %}

{% docs col_elapsed_seconds %}

Elapsed time in seconds between the current and previous observed records.

{% enddocs %}

{% docs col_expected_files %}

Number of files expected for the dataset according to the transfer audit.

{% enddocs %}

{% docs col_expected_hours %}

Number of hourly intervals expected within the applicable reporting period.

{% enddocs %}

{% docs col_expected_records %}

Number of records expected for the dataset according to the transfer audit.

{% enddocs %}

{% docs col_export_id %}

Identifier of the upstream data export associated with the record.

{% enddocs %}

{% docs col_first_observation_utc %}

UTC timestamp of the earliest contributing weather observation.

{% enddocs %}

{% docs col_forecast_error_mw %}

Signed difference between actual and forecast electricity demand in megawatts, using the upstream calculation convention.

{% enddocs %}

{% docs col_forecast_status %}

Classification describing the availability or validity of demand forecast observations.

{% enddocs %}

{% docs col_fuel_coverage_status %}

Classification describing the availability of reported fuel generation observations.

{% enddocs %}

{% docs col_fuel_covered_hours %}

Number of hourly intervals with fuel coverage according to the analytical model.

{% enddocs %}

{% docs col_fuel_observation_count %}

Number of contributing fuel generation observations.

{% enddocs %}

{% docs col_grid_date_utc %}

UTC reporting date used to group electricity grid observations.

{% enddocs %}

{% docs col_hour_ending_utc %}

UTC timestamp marking the end of the hourly observation interval.

{% enddocs %}

{% docs col_hour_key %}

Numeric surrogate key derived from the UTC hour start in YYYYMMDDHH24 format.

{% enddocs %}

{% docs col_hour_of_day %}

UTC hour of day from 0 through 23.

{% enddocs %}

{% docs col_hour_start_utc %}

UTC timestamp marking the beginning of the hourly observation interval.

{% enddocs %}

{% docs col_hourly_coverage_pct %}

Percentage of expected hourly intervals represented by observed records.

{% enddocs %}

{% docs col_invalid_file_row_keys %}

Number of records with invalid physical file-row identifiers.

{% enddocs %}

{% docs col_is_complete_utc_day %}

Indicator that the daily reporting interval satisfies the model's completeness rule.

{% enddocs %}

{% docs col_is_weekend %}

Indicator that the UTC calendar date falls on Saturday or Sunday.

{% enddocs %}

{% docs col_iso_day_of_week %}

ISO weekday number from Monday 1 through Sunday 7.

{% enddocs %}

{% docs col_iso_week %}

ISO week number associated with the UTC calendar date.

{% enddocs %}

{% docs col_iso_week_year %}

ISO week-numbering year associated with the UTC calendar date.

{% enddocs %}

{% docs col_last_observation_utc %}

UTC timestamp of the latest contributing weather observation.

{% enddocs %}

{% docs col_loaded_files %}

Number of files recorded as loaded during ingestion reconciliation.

{% enddocs %}

{% docs col_loaded_records %}

Number of records recorded as loaded during ingestion reconciliation.

{% enddocs %}

{% docs col_mae_mw %}

Mean absolute electricity demand forecast error in megawatts.

{% enddocs %}

{% docs col_manifest_sha256 %}

SHA-256 digest of the transfer manifest used for reconciliation.

{% enddocs %}

{% docs col_mape_eligible_hours %}

Number of paired forecast hours eligible for percentage error calculation.

{% enddocs %}

{% docs col_mape_pct %}

Mean absolute percentage forecast error across eligible observations.

{% enddocs %}

{% docs col_mapping_type %}

Classification of the relationship between a weather station and a balancing authority.

{% enddocs %}

{% docs col_max_reported_generation_mw %}

Maximum numeric reported electricity generation in megawatts.

{% enddocs %}

{% docs col_max_temperature_c %}

Maximum valid observed air temperature in degrees Celsius.

{% enddocs %}

{% docs col_mean_signed_error_mw %}

Average signed electricity demand forecast error in megawatts.

{% enddocs %}

{% docs col_measurement_code %}

Source measurement identifier or fuel category code.

{% enddocs %}

{% docs col_measurement_key %}

Deterministic surrogate key identifying a dataset and measurement definition.

{% enddocs %}

{% docs col_measurement_type %}

Classification of the electricity measurement represented by the observation.

{% enddocs %}

{% docs col_measurement_variant %}

Variant of the measurement retained to distinguish source reporting definitions.

{% enddocs %}

{% docs col_min_demand_mw %}

Minimum valid reported electricity demand in megawatts.

{% enddocs %}

{% docs col_min_reported_generation_mw %}

Minimum numeric reported electricity generation in megawatts.

{% enddocs %}

{% docs col_min_temperature_c %}

Minimum valid observed air temperature in degrees Celsius.

{% enddocs %}

{% docs col_missing_hours %}

Number of expected hourly intervals without observed records.

{% enddocs %}

{% docs col_missing_hours_before %}

Number of missing hourly intervals preceding the current observed record.

{% enddocs %}

{% docs col_missing_metadata_records %}

Number of records lacking required ingestion metadata.

{% enddocs %}

{% docs col_missing_precipitation_count %}

Number of contributing weather observations with missing precipitation information.

{% enddocs %}

{% docs col_month_name %}

Calendar month label associated with the UTC date.

{% enddocs %}

{% docs col_negative_fuel_observation_count %}

Number of contributing fuel observations with negative numeric generation values.

{% enddocs %}

{% docs col_negative_observations %}

Number of reported observations containing negative numeric values.

{% enddocs %}

{% docs col_numeric_observations %}

Number of reported observations containing numeric measurement values.

{% enddocs %}

{% docs col_observation_count %}

Number of contributing weather observations in the hourly aggregate.

{% enddocs %}

{% docs col_observation_id %}

Identifier of an individual normalized electricity measurement observation.

{% enddocs %}

{% docs col_observed_hours %}

Number of observed hourly intervals at the reporting grain.

{% enddocs %}

{% docs col_observed_hours_without_demand %}

Number of observed hourly intervals without valid electricity demand.

{% enddocs %}

{% docs col_observed_region_count %}

Number of distinct source region labels observed for the balancing authority.

{% enddocs %}

{% docs col_paired_forecast_hours %}

Number of hourly intervals with eligible paired actual and forecast demand.

{% enddocs %}

{% docs col_peak_demand_mw %}

Maximum valid reported electricity demand in megawatts; extreme source values require investigation.

{% enddocs %}

{% docs col_previous_observed_demand_mw %}

Electricity demand associated with the previous observed record.

{% enddocs %}

{% docs col_previous_observed_hour_utc %}

UTC timestamp associated with the previous observed hourly record.

{% enddocs %}

{% docs col_regional_net_generation_mw %}

Reported regional net electricity generation in megawatts.

{% enddocs %}

{% docs col_reported_battery_mw %}

Reported battery-related electricity generation measurement in megawatts.

{% enddocs %}

{% docs col_reported_coal_mw %}

Reported coal electricity generation in megawatts.

{% enddocs %}

{% docs col_reported_fuel_generation_mw %}

Aggregated reported fuel generation in megawatts under the upstream calculation rules.

{% enddocs %}

{% docs col_reported_generation_difference_mw %}

Difference between reported regional generation and aggregated fuel generation under the upstream calculation convention.

{% enddocs %}

{% docs col_reported_geothermal_mw %}

Reported geothermal electricity generation in megawatts.

{% enddocs %}

{% docs col_reported_hydro_excl_pump_mw %}

Reported hydroelectric generation excluding pumped storage in megawatts.

{% enddocs %}

{% docs col_reported_legacy_hydro_mw %}

Reported hydroelectric generation under the legacy source category definition.

{% enddocs %}

{% docs col_reported_natural_gas_mw %}

Reported natural gas electricity generation in megawatts.

{% enddocs %}

{% docs col_reported_nuclear_mw %}

Reported nuclear electricity generation in megawatts.

{% enddocs %}

{% docs col_reported_observations %}

Number of reported measurement observations at the aggregation grain.

{% enddocs %}

{% docs col_reported_oil_mw %}

Reported oil electricity generation in megawatts.

{% enddocs %}

{% docs col_reported_pumped_storage_mw %}

Reported pumped-storage electricity generation measurement in megawatts.

{% enddocs %}

{% docs col_reported_solar_mw %}

Reported solar electricity generation in megawatts.

{% enddocs %}

{% docs col_reported_wind_mw %}

Reported wind electricity generation in megawatts.

{% enddocs %}

{% docs col_rmse_mw %}

Root mean squared electricity demand forecast error in megawatts.

{% enddocs %}

{% docs col_rolling_24h_avg_demand_mw %}

Rolling 24-hour average electricity demand subject to the upstream completeness rule.

{% enddocs %}

{% docs col_rolling_24h_demand_count %}

Number of valid demand observations contributing to the rolling 24-hour window.

{% enddocs %}

{% docs col_rolling_24h_partial_avg_mw %}

Average available electricity demand within the rolling 24-hour window.

{% enddocs %}

{% docs col_rolling_24h_source_count %}

Number of source observations contributing to the rolling 24-hour window.

{% enddocs %}

{% docs col_source_column %}

Original source column associated with the normalized measurement.

{% enddocs %}

{% docs col_source_export_id %}

Upstream export identifier associated with the audited transfer.

{% enddocs %}

{% docs col_source_export_ids %}

Collection of upstream export identifiers contributing to the weather aggregate.

{% enddocs %}

{% docs col_source_file %}

Original upstream source file associated with the record.

{% enddocs %}

{% docs col_source_record_sha256 %}

SHA-256 digest associated with the source record payload.

{% enddocs %}

{% docs col_source_region %}

Region label associated with the balancing authority in the source data.

{% enddocs %}

{% docs col_source_row_id %}

Identifier of the upstream source row.

{% enddocs %}

{% docs col_source_schema_version %}

Version of the upstream source schema associated with the record.

{% enddocs %}

{% docs col_source_sha256 %}

SHA-256 digest associated with the upstream source file.

{% enddocs %}

{% docs col_source_transfer_run_id %}

Identifier of the selected transfer used to construct the dimension record.

{% enddocs %}

{% docs col_source_units %}

Measurement units declared by the upstream source.

{% enddocs %}

{% docs col_station %}

Identifier of the weather observation station.

{% enddocs %}

{% docs col_status %}

Overall ingestion reconciliation outcome for the audited dataset.

{% enddocs %}

{% docs col_target_table %}

Snowflake target table associated with the ingestion audit.

{% enddocs %}

{% docs col_temporal_status %}

Classification describing temporal continuity between observed hourly records.

{% enddocs %}

{% docs col_total_interchange_mw %}

Reported total electricity interchange in megawatts using the source sign convention.

{% enddocs %}

{% docs col_trace_precipitation_count %}

Number of contributing weather observations classified as trace precipitation.

{% enddocs %}

{% docs col_transfer_file_content_key %}

Snowflake file content metadata key captured during loading.

{% enddocs %}

{% docs col_transfer_file_name %}

Name or path of the transferred file loaded into Snowflake.

{% enddocs %}

{% docs col_transfer_file_row_number %}

Physical row number within the transferred file.

{% enddocs %}

{% docs col_transfer_loaded_at %}

Timestamp recorded for the Snowflake file loading operation.

{% enddocs %}

{% docs col_transfer_run_id %}

Identifier of the audited data transfer associated with the record.

{% enddocs %}

{% docs col_unmatched_records %}

Number of records that could not be matched during ingestion reconciliation.

{% enddocs %}

{% docs col_valid_demand_hours %}

Number of hourly intervals containing valid electricity demand observations.

{% enddocs %}

{% docs col_valid_precipitation_count %}

Number of contributing weather observations with valid precipitation measurements.

{% enddocs %}

{% docs col_valid_temperature_count %}

Number of contributing weather observations with valid temperature measurements.

{% enddocs %}

{% docs col_valid_wind_direction_count %}

Number of contributing weather observations with valid wind direction measurements.

{% enddocs %}

{% docs col_valid_wind_speed_count %}

Number of contributing weather observations with valid wind speed measurements.

{% enddocs %}

{% docs col_value_mw %}

Numeric electricity measurement expressed in megawatts under the source measurement definition.

{% enddocs %}

{% docs col_value_raw %}

Original textual representation of the source measurement value.

{% enddocs %}

{% docs col_value_status %}

Classification describing the availability or validity of the source measurement value.

{% enddocs %}

{% docs col_weather_avg_humidity_pct %}

Average relative humidity from the matched hourly weather observations.

{% enddocs %}

{% docs col_weather_avg_temperature_c %}

Average air temperature from the matched hourly weather observations in degrees Celsius.

{% enddocs %}

{% docs col_weather_avg_wind_speed_mps %}

Average wind speed from matched hourly weather observations in meters per second.

{% enddocs %}

{% docs col_weather_coverage_status %}

Classification describing availability of matched weather observations.

{% enddocs %}

{% docs col_weather_covered_hours %}

Number of hourly intervals with weather coverage according to the analytical model.

{% enddocs %}

{% docs col_weather_demand_pair_status %}

Classification describing the availability of paired electricity demand and weather measurements.

{% enddocs %}

{% docs col_weather_mapping_type %}

Classification of the weather station mapping used for the electricity observation.

{% enddocs %}

{% docs col_weather_max_temperature_c %}

Maximum air temperature from matched hourly weather observations in degrees Celsius.

{% enddocs %}

{% docs col_weather_min_temperature_c %}

Minimum air temperature from matched hourly weather observations in degrees Celsius.

{% enddocs %}

{% docs col_weather_observation_count %}

Number of weather observations contributing to the matched hourly weather aggregate.

{% enddocs %}

{% docs col_weather_proxy_station %}

Weather station identifier selected as a proxy for the balancing authority.

{% enddocs %}

{% docs col_weather_station_key %}

Deterministic surrogate key identifying a weather station and balancing authority mapping.

{% enddocs %}
