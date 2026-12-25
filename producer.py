import argparse
import json
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import urlopen

from dotenv import load_dotenv
import redis

load_dotenv()

QUEUE_NAME = "weather_events"

# Default locations: Hervanta (Tampere), Helsinki, and Oulu
LOCATIONS = [
    {"name": "Hervanta, Tampere", "lat": 61.4508, "lon": 23.8576},
    {"name": "Helsinki", "lat": 60.1699, "lon": 24.9384},
    {"name": "Oulu", "lat": 65.0121, "lon": 25.4651},
]


def fetch_current_weather(name: str, lat: float, lon: float) -> dict:
    params = urlencode(
        {
            "latitude": lat,
            "longitude": lon,
            "current": "temperature_2m,wind_speed_10m,precipitation",
            "wind_speed_unit": "ms",
        }
    )
    url = f"https://api.open-meteo.com/v1/forecast?{params}"
    with urlopen(url, timeout=15) as response:
        payload = json.loads(response.read().decode("utf-8"))

    current = payload["current"]
    return {
        "location_name": name,
        "latitude": lat,
        "longitude": lon,
        "temperature_c": float(current["temperature_2m"]),
        "wind_speed_ms": float(current["wind_speed_10m"]),
        "precipitation_mm": float(current.get("precipitation", 0.0)),
        "observed_at": current.get("time") or datetime.now(timezone.utc).isoformat(),
        "produced_at": datetime.now(timezone.utc).isoformat(),
    }


def publish_batch(r: redis.Redis) -> int:
    count = 0
    for loc in LOCATIONS:
        event = fetch_current_weather(loc["name"], loc["lat"], loc["lon"])
        r.rpush(QUEUE_NAME, json.dumps(event))
        print(
            f"Published: {event['location_name']} | "
            f"{event['temperature_c']}°C | wind {event['wind_speed_ms']} m/s | "
            f"precip {event['precipitation_mm']} mm"
        )
        count += 1
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish weather events to Redis.")
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Run continuously instead of publishing once.",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=30,
        help="Seconds to wait between batches when --loop is used (default: 30).",
    )
    args = parser.parse_args()

    r = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)

    if not args.loop:
        total = publish_batch(r)
        print(f"Done. Published {total} event(s) to '{QUEUE_NAME}'.")
        return

    print(
        f"Starting producer loop on '{QUEUE_NAME}' every {args.interval}s. "
        "Press Ctrl+C to stop."
    )
    try:
        while True:
            publish_batch(r)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nProducer stopped.")


if __name__ == "__main__":
    main()