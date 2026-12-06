![EMS Dashboard in Grafana](img/grafana_dashboard_full.JPG)

# iot-ems-data-pipeline-v2

End-to-end time-series data pipeline for a residential Energy Management System (EMS): edge ingestion
from a PV inverter, home battery and smart meter, data cleaning, hourly aggregation and financial
analytics on **InfluxDB 3 (SQL)**, **Python**, **GitHub Actions** and **Grafana Cloud**.

**Business objective:** measure the actual daily savings of a 10 kW PV installation coupled with a
10 kWh battery, using real telemetry and dynamic energy market prices. v2 replaces the battery
_simulation_ (Digital Twin) of [v1](https://github.com/stan-zolnierczyk/iot-ems-data-pipeline) with a
physical battery and measured savings.

👉 **Live Grafana dashboard: [https://stanzolnierczyk.grafana.net/public-dashboards/8944e607f33d4e4a9fdd7d765f767c40](https://stanzolnierczyk.grafana.net/public-dashboards/8944e607f33d4e4a9fdd7d765f767c40)**

## ✨ Key features

- **Medallion architecture** (Bronze → Silver → Gold) on InfluxDB 3 Cloud Serverless, queried with SQL.
- **Physics-aware data cleaning:** range checks, spike and step filters, reset-aware daily counters,
  gap-free 1-minute grid ([rules specification](rules/silver_layer_data_cleaning_rules.md)).
- **Real savings:** self-consumed energy valued at the grid tariff, exported energy valued at 15-minute
  market prices (RCE) according to Polish net-billing rules.
- **Zero-cost stack:** serverless execution on GitHub Actions, free-tier cloud services, Git-tracked CSV
  archive with unlimited retention.
- **Idempotent, incremental ETL:** every run safely re-processes and overwrites its recent window.

## 🏗️ Architecture

```mermaid
flowchart TD
    subgraph EDGE["🏠 Edge (Grenton smart home)"]
        DEV["Huawei SUN2000 inverter<br>LUNA2000 battery · DTSU666 meter"] -->|Modbus TCP| GW["Grenton GateModbus / GateHttp"]
        WS["Elsner weather station"] --> GW
    end
    PSE["PSE public API<br>RCE market prices"]

    subgraph BRONZE["🥉 Bronze · raw"]
        B[("power · energy · battery_soc<br>irradiation · exported_energy_price")]
    end
    subgraph SILVER["🥈 Silver · clean, 1-minute grid"]
        S[("power_clean · energy_clean<br>battery_soc_clean")]
    end
    subgraph GOLD["🥇 Gold · business metrics"]
        G[("power_hourly · energy_hourly<br>battery_soc_hourly · savings_hourly")]
    end

    GW -->|"HTTP POST, Line Protocol, every 60 s"| B
    PSE -->|bronze_price_rce.py| B
    B -->|silver_layer.py| S
    S -->|"gold_aggregator.py<br>gold_energy_savings.py"| G
    G -->|"gold_daily_archive.py (daily)"| CSV["💾 data/daily_ems_report.csv"]
    G & S --> GRA["📊 Grafana Cloud"]
    CSV -->|Infinity plugin| GRA
```

All Python steps run on GitHub Actions: the ETL workflow every 5 minutes, the archive workflow daily.

## 🛠️ Pipeline stages

### 🥉 1. Bronze layer: ingestion

- **Edge:** a Grenton GateModbus module reads the Huawei SUN2000 hybrid inverter, LUNA2000 battery and
  DTSU666 bi-directional meter over **Modbus TCP**. Readings are range-checked at the edge (invalid
  values, e.g. Huawei `0x7FFFFFFF` markers, keep the previous value). No business logic is applied, so
  raw data stays traceable: **"raw data is immutable"**.
- **Transport:** every 60 s a Grenton GateHttp script serialises the readings to InfluxDB Line Protocol
  and sends them via HTTP POST to the InfluxDB 3 Cloud REST API (database `EMS-2`).
- **Market prices:** `bronze_price_rce.py` fetches the 15-minute RCE prices (PLN/MWh, published a day
  ahead) from the public PSE API into `exported_energy_price`.

| Table                     | Series (`device` / `measurement_type`)                                                                                |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `power`                   | `SUN2000/activePower`, `SUN2000/peakPower`, `LUNA2000/chargeDischargePower`, `DTSU666/powerBalance`                   |
| `energy` (daily counters) | `SUN2000/production`, `DTSU666/import`, `DTSU666/export`, `LUNA2000/currentDayCharge`, `LUNA2000/currentDayDischarge` |
| `battery_soc`             | `LUNA2000/stateOfCharge`                                                                                              |
| `irradiation`             | `ELSNER/irradiation`                                                                                                  |
| `exported_energy_price`   | `PSE/rce`                                                                                                             |

### 🥈 2. Silver layer: cleaning and validation (`silver_layer.py`)

- **Incremental loading:** each table has its own watermark (last processed minute). Every run
  re-processes the last 15 minutes and continues filters from the last clean value, which makes the
  pipeline robust to irregular GitHub Actions schedules and late data.
- **1-minute grid:** every series gets a value for every minute (interpolation for power, previous
  valid value for counters and state of charge).
- **Validation:** physical ranges per device, rolling-median spike filter, state-of-charge step filter
  (max. 2 pp/min), non-decreasing daily counters with midnight reset detection (the inverter and
  the controller reset their counters a few minutes apart).
- **Virtual metering:** building consumption is derived from clean data:
  `consumption = production + import − export`
  (power: `(activePower − chargeDischargePower) − powerBalance`).

Full rules, parameters and known limitations: [rules/silver_layer_data_cleaning_rules.md](rules/silver_layer_data_cleaning_rules.md).

### 🥇 3. Gold layer: business metrics

**`gold_aggregator.py`**: clock-aligned hourly buckets (labelled with the start of the hour):

- `power_hourly`: mean power per hour (daily peak power taken at the end of the hour).
- `energy_hourly`: energy per hour as the sum of per-minute counter increments. Midnight resets are
  handled per minute, so no energy is lost in the reset hour; consumption is computed from the
  increments of production, import and export.
- `battery_soc_hourly`: state of charge at the end of each hour.

**`gold_energy_savings.py`**: hourly savings in PLN (`savings_hourly`):

$$\text{Self-consumption savings} = (\text{consumption} - \text{import}) \times \text{tariff price}$$
$$\text{Export revenue} = \sum_{\text{minutes}} \text{export} \times \max(\text{RCE}, 0) \times 1.23$$

- `consumption − import` is the inverter's AC energy used on site (direct PV plus battery discharge),
  so the battery needs no separate term; the formula assumes the battery charges from PV only.
- The tariff price is a flat G11 rate (`IMPORTED_ENERGY_PRICE`). Export revenue follows net-billing:
  negative prices earn nothing and RCE is multiplied by 1.23 for the prosumer deposit.

### 💾 4. Long-term archive (`gold_daily_archive.py`)

A daily workflow (00:05 UTC) aggregates the previous **local** day (Europe/Warsaw, DST-aware) into one
row of [data/daily_ems_report.csv](data/daily_ems_report.csv), then commits and pushes it. This bypasses
the 30-day retention of the free InfluxDB tier at zero cost.

Columns: `date`, `production_kwh`, `import_kwh`, `export_kwh`, `consumption_kwh`, `battery_charge_kwh`,
`battery_discharge_kwh`, `daily_savings_pln`, `daily_irradiation` (sum of 1-minute sensor readings,
linearly interpolated over gaps).

### 📊 5. Visualisation: Grafana Cloud

The dashboard reads Silver and Gold tables through the InfluxDB data source and the CSV archive through
the Infinity plugin. It shows power balance, PV production, stored battery energy, hourly energy flows,
export prices, daily totals and cumulative savings. The dashboard definition is version-controlled as
JSON ([src/grafana_EMS_dashboard.json](src/grafana_EMS_dashboard.json), _dashboard as code_).

## 📁 Repository structure

```text
├── .github/workflows/
│   ├── ems_pipeline.yml        # every 5 min: Silver → Gold → RCE prices → savings
│   └── daily_archive.yml       # daily: archive row + git commit
├── src/
│   ├── config.py               # environment configuration
│   ├── bronze_price_rce.py     # RCE prices from the PSE API
│   ├── silver_layer.py         # cleaning and validation
│   ├── gold_aggregator.py      # hourly aggregates
│   ├── gold_energy_savings.py  # hourly savings in PLN
│   ├── gold_daily_archive.py   # daily CSV archive
│   └── grafana_EMS_dashboard.json
├── rules/                      # data cleaning specification
├── data/daily_ems_report.csv   # long-term archive
└── future updates/             # planned changes
```

## ⚙️ Setup

1. Create an InfluxDB 3 Cloud Serverless database (bucket) and a token with read/write access.
2. Add repository secrets (_Settings → Secrets and variables → Actions_): `INFLUX_HOST`, `INFLUX_TOKEN`,
   `INFLUX_DATABASE` and optionally `INFLUX_ORG`.
3. Point the edge gateway at the same database (Line Protocol, tags `device` and `measurement_type`,
   field `value`).
4. Import `src/grafana_EMS_dashboard.json` into Grafana and select your data sources.

Local run (Python 3.12):

```bash
pip install -r requirements.txt
cp .env.example .env            # fill in the token
python src/silver_layer.py      # or any other stage
```

## 🚧 Limitations and roadmap

- **Data quality:** known limitations of the cleaning rules (e.g. in-range corrupted power readings)
  are listed in the [rules specification](rules/silver_layer_data_cleaning_rules.md#8-known-limitations).
- **Grafana queries** still use Flux; migration to SQL is described in
  [future updates/Grafana_FluxToSQL.md](future%20updates/Grafana_FluxToSQL.md).
- **Edge resilience:** HTTP POST has no local buffer; MQTT with QoS 1/2 and an edge broker would prevent
  data loss during internet outages.
- **Orchestration:** GitHub Actions cron runs can be delayed; production deployments would use a
  dedicated scheduler (e.g. Airflow, Prefect) and compute environment.
- **Storage:** the Git-tracked CSV could be replaced by object storage (e.g. S3 with Delta/Iceberg tables).
- **Alerting:** automatic alerts on abnormal behaviour (e.g. battery charging from the grid, missing data).

## 📄 License

[MIT](LICENSE)
