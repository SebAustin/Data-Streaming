# Optimizing Public Transportation with Apache Kafka

A real-time streaming event pipeline built with Apache Kafka and its ecosystem to monitor Chicago Transit Authority (CTA) train lines. The system simulates train movements, turnstile entries, and weather conditions, displaying live status on a web dashboard.

## Architecture

```
                                    ┌──────────────┐
                                    │   Postgres   │
                                    │  (stations)  │
                                    └──────┬───────┘
                                           │ JDBC Source
┌──────────────────┐                       ▼
│  Station.run()   │──AvroProducer──► arrivals.*          ──────────────────────────►│
│  Turnstile.run() │──AvroProducer──► turnstile.v1 ──KSQL──► TURNSTILE_SUMMARY ────►│ Tornado
│  Weather.run()   │──REST Proxy───► weather.v1    ────────────────────────────────►│ Web UI
│  JDBC Connector  │──Kafka Connect─► cta.stations ──Faust──► stations.table.v1 ───►│ :3001
└──────────────────┘                                                                │
     Producers                              Kafka Topics + Stream Processing         Consumer
```

### Components

| Component | Purpose |
|---|---|
| **Kafka Producers** | Emit train arrival and turnstile events via AvroProducer |
| **REST Proxy** | Weather data sent to Kafka via HTTP (simulates legacy hardware) |
| **Kafka Connect** | JDBC Source Connector loads station metadata from PostgreSQL |
| **Faust** | Stream processor transforms station data into a lookup table |
| **KSQL** | Aggregates turnstile events into per-station counts |
| **Tornado Server** | Consumes all topics and renders a live status dashboard |

## Prerequisites

- Docker and Docker Compose
- Python 3.9+
- 16GB+ RAM and 4-core CPU recommended

## Project Structure

```
├── docker-compose.yaml          # Kafka ecosystem + Postgres
├── db/
│   └── init.sql                 # Postgres schema and seed data
├── producers/
│   ├── simulation.py            # Main simulation entry point
│   ├── connector.py             # Kafka Connect JDBC configuration
│   ├── requirements.txt
│   └── models/
│       ├── producer.py          # Base Kafka producer class
│       ├── station.py           # Train arrival event producer
│       ├── turnstile.py         # Turnstile event producer
│       ├── weather.py           # Weather event producer (REST Proxy)
│       ├── line.py              # Train line simulation logic
│       ├── train.py             # Train model
│       ├── turnstile_hardware.py# Ridership simulation
│       └── schemas/             # Avro schemas (key + value)
├── consumers/
│   ├── server.py                # Tornado web server
│   ├── consumer.py              # Base Kafka consumer class
│   ├── faust_stream.py          # Faust stream processor
│   ├── ksql.py                  # KSQL table creation
│   ├── topic_check.py           # Topic existence utility
│   ├── requirements.txt
│   ├── models/
│   │   ├── line.py              # Line model (routes messages)
│   │   ├── lines.py             # Lines collection
│   │   ├── station.py           # Station model
│   │   └── weather.py           # Weather model
│   └── templates/
│       └── status.html          # Dashboard template
└── startup/
    └── cta_stations.csv         # CTA station seed data
```

## Topic Naming Convention

| Topic | Format | Source |
|---|---|---|
| Arrivals | `org.chicago.cta.station.arrivals.<station_name>` | AvroProducer |
| Turnstile | `org.chicago.cta.station.turnstile.v1` | AvroProducer |
| Weather | `org.chicago.cta.weather.v1` | REST Proxy |
| Stations (raw) | `org.chicago.cta.stations` | Kafka Connect |
| Stations (transformed) | `org.chicago.cta.stations.table.v1` | Faust |
| Turnstile Summary | `TURNSTILE_SUMMARY` | KSQL |

## Running the Project

### 1. Start Infrastructure

```bash
docker-compose up -d
```

Wait 3-5 minutes for all services to initialize. Verify with:

```bash
docker-compose ps
```

All 10 services should show as `Up`:

| Service | Port | Purpose |
|---|---|---|
| zookeeper | 2181 | Kafka coordination |
| kafka0 | 9092 | Kafka broker |
| schema-registry | 8081 | Avro schema registry |
| rest-proxy | 8082 | Kafka REST Proxy |
| connect | 8083 | Kafka Connect |
| ksql | 8088 | KSQL server |
| connect-ui | 8084 | Connect management UI |
| topics-ui | 8085 | Topic browser UI |
| schema-registry-ui | 8086 | Schema browser UI |
| postgres | 5433 | CTA stations database |

### 2. Start the Producer (Terminal 1)

```bash
cd producers
python3.9 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
pip install "numpy<2"
python simulation.py
```

### 3. Start the Faust Stream Processor (Terminal 2)

```bash
cd consumers
python3.9 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
faust -A faust_stream worker -l info
```

### 4. Run KSQL Setup (Terminal 3)

```bash
cd consumers
source venv/bin/activate
python ksql.py
```

### 5. Start the Consumer Web Server (Terminal 4)

```bash
cd consumers
source venv/bin/activate
python server.py
```

### 6. View the Dashboard

Open http://localhost:3001 in your browser. The page auto-refreshes every 10 seconds.

## Stopping

```bash
# Stop Python processes with Ctrl+C in each terminal, then:
docker-compose down
```

To also remove volumes:

```bash
docker-compose down -v
```

## Verifying the Pipeline

Check schemas are registered:

```bash
curl http://localhost:8081/subjects | python3 -m json.tool
```

Check the JDBC connector status:

```bash
curl http://localhost:8083/connectors/stations/status | python3 -m json.tool
```

Check topics exist:

```bash
curl http://localhost:8082/topics | python3 -m json.tool
```

Delete a misconfigured connector:

```bash
curl -X DELETE http://localhost:8083/connectors/stations
```
