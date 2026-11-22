# Realtime Processing

Consumes `trip_updates` and `vehicle_positions` from Kafka, adds scheduled arrival times and delays from the
static GTFS timetable, and publishes the result to `trip_delays`.

## How to run

### With Docker

From the repository root (Kafka and ingestion start with it):

```bash
docker compose up --build broker ingestion realtime-processing
```

### Locally

```bash
docker compose up broker ingestion                                   # from the repository root
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 uv run processor.py           # from this folder
```

## GTFS Data Model
The GTFS data model is a relational database schema that describes public transportation systems.
The following diagram illustrates the relationships between the main entities in the GTFS data model:
```mermaid
erDiagram
  AGENCY ||--o{ ROUTES : operates
  ROUTES ||--o{ TRIPS : has
  CALENDAR ||--o{ TRIPS : "runs on"
  TRIPS ||--|{ STOP_TIMES : "stops at"
  STOPS ||--o{ STOP_TIMES : "visited in"
  TRIPS }o--|{ SHAPES : "follows path"
  TRIPS ||--o| FREQUENCIES : "headway rule"
```

The following diagram illustrates the attributes of each entity in the GTFS data model for the CTP data:
```mermaid
erDiagram
  AGENCY ||--o{ ROUTES : operates
  ROUTES ||--o{ TRIPS : has
  CALENDAR ||--o{ TRIPS : "runs on"
  TRIPS ||--|{ STOP_TIMES : "stops at"
  STOPS ||--o{ STOP_TIMES : "visited in"
  TRIPS }o--|{ SHAPES : "follows path"
  TRIPS ||--o| FREQUENCIES : "headway rule"

  AGENCY {
    string agency_id PK "2"
    string agency_name "CTP Cluj"
    string agency_url
    string agency_timezone "Europe/Bucharest"
    string agency_lang "ro"
    string agency_fare_url
    string agency_phone
  }

  ROUTES {
    string route_id PK "internal code, e.g. 20"
    string agency_id FK
    string route_short_name "public line name, e.g. 28B"
    string route_long_name "Polus Center - P-ta M. Viteazul"
    string route_desc "empty"
    int route_type "3 bus, 11 trolleybus, 0 tram"
    string route_color "hex, e.g. 3c4e9a"
    string route_text_color "hex"
    string route_url
  }

  CALENDAR {
    string service_id PK "LV, S, D, LD"
    int monday "1 = runs"
    int tuesday
    int wednesday
    int thursday
    int friday
    int saturday
    int sunday
    date start_date "YYYYMMDD"
    date end_date "YYYYMMDD"
  }

  TRIPS {
    string trip_id PK "e.g. 20_1_S_6_1240"
    string route_id FK
    string service_id FK
    string trip_headsign "destination, e.g. VIVO Sosire"
    int direction_id "0 or 1"
    string shape_id FK
    int wheelchair_accessible "0 = no info"
    int bikes_allowed "2 = not allowed"
  }

  STOP_TIMES {
    string trip_id PK, FK
    int stop_sequence PK "position in trip, from 0"
    string arrival_time "HH:MM:SS, may exceed 24:00"
    string departure_time "HH:MM:SS"
    string stop_id FK
  }

  STOPS {
    string stop_id PK
    string stop_name "e.g. Disp. Clăbucet"
    string stop_desc "empty"
    float stop_lat
    float stop_lon
  }

  SHAPES {
    string shape_id PK "e.g. 20_1"
    int shape_pt_sequence PK "point order"
    float shape_pt_lat
    float shape_pt_lon
  }

  FREQUENCIES {
    string trip_id PK, FK "only the 183_*_freq trips"
    string start_time "08:00:00"
    string end_time "23:30:00"
    int headway_secs "3600 = hourly"
    int exact_times "0 = approximate"
  }
```

## Tests

```bash
uv run python -m unittest discover -s tests
```
