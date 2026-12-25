import argparse
import json
import os
from dotenv import load_dotenv
import psycopg
import redis

load_dotenv()

QUEUE_NAME = "weather_events"


def evaluate_alerts(event: dict) -> list[tuple[str, str, str]]:
    """Returns a list of (alert_type, severity, message) tuples."""
    alerts: list[tuple[str, str, str]] = []
    temp = float(event["temperature_c"])
    wind = float(event["wind_speed_ms"])
    precip = float(event.get("precipitation_mm", 0.0))
    loc = event["location_name"]

    if temp <= -10.0:
        alerts.append(
            (
                "SEVERE_COLD",
                "HIGH",
                f"Severe cold in {loc}: {temp}°C (threshold <= -10.0°C).",
            )
        )
    elif temp <= 0.0:
        alerts.append(
            (
                "FREEZING_TEMP",
                "MEDIUM",
                f"Sub-zero / freezing temperature in {loc}: {temp}°C.",
            )
        )

    if wind >= 10.0:
        alerts.append(
            (
                "STRONG_WIND",
                "HIGH",
                f"Strong wind in {loc}: {wind} m/s (threshold >= 10.0 m/s).",
            )
        )

    if precip > 0.0:
        alerts.append(
            (
                "PRECIPITATION",
                "LOW",
                f"Active precipitation in {loc}: {precip} mm.",
            )
        )

    return alerts


def process_one_event(conn, event: dict) -> int:
    triggered_alerts = evaluate_alerts(event)

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO weather_readings (
                location_name,
                latitude,
                longitude,
                temperature_c,
                wind_speed_ms,
                precipitation_mm,
                observed_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING id;
            """,
            (
                event["location_name"],
                float(event["latitude"]),
                float(event["longitude"]),
                float(event["temperature_c"]),
                float(event["wind_speed_ms"]),
                float(event.get("precipitation_mm", 0.0)),
                event["observed_at"],
            ),
        )
        reading_id = cur.fetchone()[0]

        for alert_type, severity, message in triggered_alerts:
            cur.execute(
                """
                INSERT INTO weather_alerts (
                    reading_id,
                    location_name,
                    alert_type,
                    severity,
                    message
                )
                VALUES (%s, %s, %s, %s, %s);
                """,
                (
                    reading_id,
                    event["location_name"],
                    alert_type,
                    severity,
                    message,
                ),
            )

    conn.commit()
    return len(triggered_alerts)


def consume_events(loop: bool = False) -> None:
    r = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    database_url = os.environ["DATABASE_URL"]

    with psycopg.connect(database_url) as conn:
        if not loop:
            processed = 0
            while True:
                raw_event = r.lpop(QUEUE_NAME)
                if raw_event is None:
                    break
                event = json.loads(raw_event)
                alert_count = process_one_event(conn, event)
                processed += 1
                print(
                    f"Processed reading for {event['location_name']} "
                    f"({event['temperature_c']}°C) -> {alert_count} alert(s) saved."
                )
            print(f"Done. Processed {processed} queued event(s).")
            return

        print(f"Listening continuously on '{QUEUE_NAME}'... Press Ctrl+C to stop.")
        try:
            while True:
                item = r.blpop(QUEUE_NAME, timeout=5)
                if item is None:
                    continue
                _, raw_event = item
                event = json.loads(raw_event)
                alert_count = process_one_event(conn, event)
                print(
                    f"Processed reading for {event['location_name']} "
                    f"({event['temperature_c']}°C) -> {alert_count} alert(s) saved."
                )
        except KeyboardInterrupt:
            print("\nConsumer stopped.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Consume weather events from Redis.")
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Keep listening continuously for new events.",
    )
    args = parser.parse_args()
    consume_events(loop=args.loop)


if __name__ == "__main__":
    main()