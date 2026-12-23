# Historical API and Batch Ingestion

## Objective

Implement reproducible historical energy and weather
ingestion with bounded API requests, source reconciliation,
content-addressed Raw storage and persistent audit reports.

## Implemented Components

- Reusable HTTP client with bounded responses and retries.
- Approved source endpoints and redirect prevention.
- Secure file-based EIA credential loading.
- Deterministic EIA pagination.
- Source schema and logical identifier validation.
- Independent hourly completeness assessment.
- Historical IEM ASOS weather ingestion.
- Missing-value and trace precipitation profiling.
- Immutable application-level Raw publications.
- SHA-256 content and request scope identities.
- Verified idempotent publication.
- Separate revisions for changed source content.
- Persistent operational ingestion audit reports.
- Configurable historical batch windows.
- Automated regression and controlled failure tests.

## Historical Window

Validated calendar window:

- Start inclusive: 2024-07-01.
- End exclusive: 2024-08-01.

EIA hour-ending bounds:

- First observation: 2024-07-01T01.
- Final observation: 2024-08-01T00.

Weather observations use UTC timestamps and are assigned
to left-closed, right-open hourly intervals.

The month was retrieved using two non-overlapping
calendar windows: July 1-7 and July 8-31.

## Raw Storage Layout

Raw publications are organized by dataset,
request scope identity and source content revision.

    raw/
      eia_region_data/
      eia_fuel_data/
      iem_weather/

Each publication contains a data file and a manifest.

EIA source records are preserved in deterministic JSON
serialization. The original complete API envelope is
not stored because it may contain request credentials.

IEM weather CSV publication preserves the exact
downloaded response bytes.

A repeated publication of identical content within
the same request scope verifies and reuses the existing
publication. Changed content creates a separate revision.

The scope identity excludes pagination offsets and
page sizes.

Publication uses temporary staging, file synchronization
and same-filesystem directory rename.

## Audit Reports

Operational audit reports are stored under:

    audit/ingestion/

Each audited execution contains a unique run identifier,
execution status, UTC timestamps, duration, request scope
and publication lineage.

Successful execution does not imply complete source
coverage. Coverage measurements are recorded separately.

Failure reports contain the exception type rather than
raw exception messages.

The original publication manifest remains unchanged
when identical content is reused.

## Validated Monthly Results

| Metric | Result |
|---|---:|
| Historical calendar days | 31 |
| Balancing authorities | 2 |
| Weather stations | 2 |
| Regional energy records | 5,952 |
| Fuel generation records | 11,154 |
| LAX weather records | 952 |
| DFW weather records | 828 |
| Total weather records | 1,780 |
| Total persisted Raw records | 18,886 |
| Verified unique energy records | 17,106 |
| Expected region-hours | 1,488 |
| Matched energy-weather region-hours | 1,488 |
| Energy-weather hourly key coverage | 100% |
| Expected fuel observations in observed groups | 11,160 |
| Missing fuel observations | 6 |
| Fuel completeness | 99.9462% |
| Cross-window duplicate energy observations | 0 |
| Duplicate weather observations | 0 |
| Permanent Raw publications | 8 |
| Permanent Raw files | 16 |
| Original sample files preserved | 8 |
| Successful audited executions | 8 |
| Automated tests passed | 119 |

## Source Completeness Findings

Six ERCO fuel generation observations were absent
from the expected calendar of the 15 observed
region-fuel groups.

The missing source keys were:

| Fuel code | Hour ending UTC |
|---|---|
| NUC | 2024-07-16T04 |
| SUN | 2024-07-16T04 |
| WAT | 2024-07-15T22 |
| WAT | 2024-07-15T23 |
| WAT | 2024-07-16T05 |
| WAT | 2024-07-25T05 |

The reported API totals matched retrieved record counts.
Missing observations were not fabricated or replaced
with zeros.

Both historical windows contained the same 15 observed
region-fuel groups.

Fuel coverage is assessed within observed groups and
does not establish the completeness of unreported
fuel categories.

## Execution

Activate the project environment:

```bash
source .venv/bin/activate

export ENERGYGRID_DATA_ROOT="/absolute/path/to/data"
```

Run historical energy ingestion:

```bash
python -m src.ingestion.eia_historical \
    --dataset all \
    --page-length 5000
```

Run historical weather ingestion:

```bash
python -m src.ingestion.weather_historical \
    --station all
```

Execute a historical batch:

```bash
python -m src.ingestion.historical_batch \
    --start-date 2024-07-08 \
    --end-date 2024-08-01 \
    --window-days 31 \
    --page-length 5000
```

## Operational Limitations

- Source records may be revised by upstream providers.
- Missing source observations are not replaced with zeros.
- Weather stations represent geographic proxies.
- Raw storage immutability is enforced at the application level.
- Successful ingestion does not guarantee complete source coverage.
- Historical forecast comparisons are retrospective.
- Raw publications and audit reports are separate operations.
