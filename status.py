import os
from dotenv import load_dotenv
import psycopg
import redis

load_dotenv()

QUEUE_NAME = "weather_events"


def show_status() -> None:
    r = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    queue_len = r.llen(QUEUE_NAME)

    print("=== WEATHER ALERT PIPELINE STATUS ===")
    print(f"Redis queue ('{QUEUE_NAME}') pending events: {queue_len}\n")

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, location_name, temperature_c, wind_speed_ms, precipitation_mm, observed_at
                FROM weather_readings
                ORDER BY id DESC
                LIMIT 5;
                """
            )
            readings = cur.fetchall()

            cur.execute(
                """
                SELECT id, reading_id, location_name, alert_type, severity, message, triggered_at
                FROM weather_alerts
                ORDER BY id DESC
                LIMIT 10;
                """
            )
            alerts = cur.fetchall()

    print("--- Recent Readings (up to 5) ---")
    if not readings:
        print("No readings stored yet.")
    for row in readings:
        print(
            f"#{row[0]} | {row[1]} | {row[2]}°C | wind {row[3]} m/s | "
            f"precip {row[4]} mm | obs {row[5]}"
        )

    print("\n--- Recent Alerts (up to 10) ---")
    if not alerts:
        print("No alerts triggered yet.")
    for row in alerts:
        print(
            f"Alert #{row[0]} (Reading #{row[1]}) | [{row[4]}] {row[3]} "
            f"in {row[2]}: {row[5]}"
        )


if __name__ == "__main__":
    show_status()