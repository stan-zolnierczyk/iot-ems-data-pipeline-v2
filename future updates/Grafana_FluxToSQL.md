# Grafana: migracja zapytań z Flux na SQL

Instrukcja przejścia dashboardu [`src/grafana_EMS_dashboard.json`](../src/grafana_EMS_dashboard.json)
z zapytań Flux na SQL (InfluxDB 3 Cloud Serverless, baza `EMS-2`).

Trzeba dodać w Grafanie drugie źródło danych InfluxDB z językiem SQL, przepiąć na nie panele
i przepisać zapytania. Zmienić trzeba też kilka ustawień, które zależą od nazw serii z Flux.
Panelu **Total Savings** (Infinity, CSV z GitHub) to nie dotyczy.

---

## 1. Nowe źródło danych

W Grafanie język zapytań (Flux, InfluxQL albo SQL) ustawia się dla całego źródła danych, a nie dla
pojedynczego zapytania. Dlatego zostaw obecne źródło i dodaj obok drugie:

*Connections → Data sources → Add → InfluxDB*:

| Ustawienie | Wartość |
|---|---|
| Query language | SQL |
| URL | `https://eu-central-1-1.aws.cloud2.influxdata.com` |
| Database | `EMS-2` |
| Token | najlepiej osobny token tylko do odczytu, z dostępem wyłącznie do `EMS-2` |
| Insecure connection | wyłączone |

Potem *Save & test*. Obecne źródło Flux można usunąć, gdy wszystkie panele będą już na SQL.

---

## 2. Zapytania SQL dla paneli

`$__timeFilter(time)` to makro Grafany, które wstawia zakres czasu dashboardu, tak jak `range(...)`
w Flux. Zapytania SQL muszą mieć `ORDER BY time`.

### Power Balance

```sql
SELECT time, value AS "Power Balance"
FROM power_clean
WHERE measurement_type = 'powerBalance' AND $__timeFilter(time)
ORDER BY time
```

### PV Energy Production oraz Total Today

```sql
SELECT time, value AS production
FROM energy_hourly
WHERE measurement_type = 'production' AND $__timeFilter(time)
ORDER BY time
```

### Stored Energy

```sql
SELECT time, value / 10.0 AS "Stored Energy"
FROM battery_soc_clean
WHERE measurement_type = 'stateOfCharge' AND $__timeFilter(time)
ORDER BY time
```

### Exported Energy Price

```sql
SELECT time, value / 813.0 AS "Price"
FROM exported_energy_price
WHERE measurement_type = 'rce' AND $__timeFilter(time)
ORDER BY time
```

### Import / Export / Consumption (wykres godzinowy i wskaźnik dobowy)

Zapytanie zwraca jedną kolumnę na serię:

```sql
SELECT time,
       MAX(CASE WHEN measurement_type = 'import'      THEN value END) AS import,
       MAX(CASE WHEN measurement_type = 'export'      THEN value END) AS export,
       MAX(CASE WHEN measurement_type = 'consumption' THEN value END) AS consumption
FROM energy_hourly
WHERE measurement_type IN ('import', 'export', 'consumption') AND $__timeFilter(time)
GROUP BY time
ORDER BY time
```

---

## 3. Ustawienia, które przestaną działać

Flux zwraca każdą serię jako osobną ramkę z etykietami, np.
`value {device="DTSU666", measurement_type="import"}`. SQL zwraca zwykłą tabelę, w której serie
nazywają się tak jak kolumny. Przez to:

1. **`displayName: ${__field.labels.measurement_type}`** na wykresie godzinowym i we wskaźniku dobowym
   zwróci pustą nazwę, bo SQL nie zwraca etykiet. Usuń to pole: nazwy serii (`import`, `export`,
   `consumption`) pochodzą wtedy z nazw kolumn.
2. **Override'y wskaźnika dobowego** (`byName: value {device="DTSU666", measurement_type="import"}`,
   analogicznie `export`) nie znajdą serii. Zmień ich dopasowanie na `byName: import`
   i `byName: export`.
3. **Override ceny eksportu** (`byName: value`) zmień na `byName: Price`. Można też przenieść kolor
   do ustawień domyślnych i usunąć override, bo panel ma tylko jedną serię.
4. **Override'y kolorów na wykresie godzinowym** dopasowują się wyrażeniem regularnym
   (`.*import.*` itd.), więc zadziałają bez zmian.
5. **Panele z jedną serią** (Power Balance, Production, Total Today, Stored Energy) mają nazwę
   ustawioną w `displayName`, więc bez zmian.

---

## 4. Kolejność pracy

1. Dodaj źródło danych SQL (punkt 1).
2. Przepinaj panele po jednym: zmień źródło, wklej zapytanie, popraw ustawienia z punktu 3
   i porównaj wynik z wersją Flux.
3. Na koniec wyeksportuj dashboard do [`src/grafana_EMS_dashboard.json`](../src/grafana_EMS_dashboard.json)
   i usuń źródło Flux.

**Alternatywa:** zamiast ręcznie w edytorze, wszystkie zmiany można wprowadzić bezpośrednio w pliku
JSON dashboardu i zaimportować go do Grafany. Potrzebny jest do tego tylko **UID nowego źródła danych
SQL**. Znajduje się on w adresie strony źródła (`.../datasources/edit/<UID>`). W JSON pojawia się jako
`"datasource": {"name": "..."}`, tak jak obecne `aflktfvuwfxmod`.
