# Event-Driven Weather Alert System

An event-driven weather monitoring and alerting pipeline built with **Python 3**, **Upstash Redis** (event queue), and **Neon PostgreSQL** (persistent storage), fetching live weather data from **Open-Meteo**.

## Architecture Overview

1. **Producer (`producer.py`)**: Fetches current weather conditions (`temperature_c`, `wind_speed_ms`, `precipitation_mm`) for configured locations and pushes JSON events onto the `weather_events` queue in Upstash Redis.
2. **Event Queue (Upstash Redis)**: Decouples data collection from alert evaluation and database writes so events can be buffered and processed asynchronously.
3. **Consumer (`consumer.py`)**: Pops events from `weather_events`, stores each reading in `weather_readings` in Neon PostgreSQL, evaluates alert rules (`FREEZING_TEMP`, `SEVERE_COLD`, `STRONG_WIND`, `PRECIPITATION`), and records triggered alerts in `weather_alerts`.
4. **Status Monitor (`status.py`)**: Shows how many events are waiting in Redis along with recent readings and alerts from PostgreSQL.

## Project Structure

- `init_db.py`: Creates the `weather_readings` and `weather_alerts` tables and indexes in Neon PostgreSQL.
- `producer.py`: Fetches live weather data and publishes events to Redis (supports `--loop` and `--interval`).
- `consumer.py`: Consumes Redis events, saves readings/alerts to PostgreSQL (supports `--loop`).
- `status.py`: Displays current queue depth, recent readings, and recent alerts.
- `requirements.txt`: Python dependencies used by the project.
- `.env`: Local environment variables (`DATABASE_URL` and `REDIS_URL`), excluded via `.gitignore`.

## Setup

1. Create a `.env` file in the project root containing your connection strings (do not commit `.env` to Git):
   ```env
   DATABASE_URL="your_neon_postgresql_connection_string"
   REDIS_URL="your_upstash_redis_connection_string"