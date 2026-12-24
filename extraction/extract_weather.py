import json
import time
from pathlib import Path
import requests

try:
    from .extract_geocoding import find_city_date
except ImportError:
    from extract_geocoding import find_city_date


def city_coordinate(path="include/football/geocoding/city_coordinates.json"):
    with Path(path).open("r", encoding="utf-8") as f:
        return json.load(f)


def group_dates_by_city(city_dates):
    grouped_dates = {}
    for city, date in city_dates:
        grouped_dates.setdefault(city, []).append(date)
    return grouped_dates


def get_city_date_range(grouped_dates):
    return {
        city: {"start_date": min(dates), "end_date": max(dates)}
        for city, dates in grouped_dates.items()
    }


def fetch_weather_for_city(session, lat, lon, start_date, end_date):
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": start_date,
        "end_date": end_date,
        "daily": (
            "weather_code,temperature_2m_max,temperature_2m_min,"
            "precipitation_sum,rain_sum,snowfall_sum,precipitation_hours,"
            "wind_speed_10m_max,wind_gusts_10m_max"
        ),
        "timezone": "auto",
    }
    return session.get(url, params=params, timeout=(15, 30))


def filter_needed_dates(daily, needed_dates):
    needed_date_set = set(needed_dates)
    rows = []
    for position, date in enumerate(daily["time"]):
        if date in needed_date_set:
            row = {"date": date}
            for name, values in daily.items():
                if name != "time":
                    row[name] = values[position]
            rows.append(row)
    return rows





def extract_weather():
    city_dates = find_city_date()
    needed_dates_by_city = group_dates_by_city(city_dates)
    city_date_ranges = get_city_date_range(needed_dates_by_city)
    city_coordinates = city_coordinate()

    weather_dir = Path("include/football/weather/raw")
    weather_dir.mkdir(parents=True, exist_ok=True)

    saved, skipped, failed = 0, 0, []

    with requests.Session() as session:
        for city, date_range in sorted(city_date_ranges.items()):
            weather_path = weather_dir / f"{city}.json"


            if weather_path.exists():
                print(f"Skipping {weather_path.name}: file already exists.")
                skipped += 1
                continue

            coords = city_coordinates.get(city)
            if (
                not coords
                or coords.get("latitude") is None
                or coords.get("longitude") is None
            ):
                print(
                    f"Skipping {weather_path.name}: missing coordinates for {city}. "
                    "Moving to next city."
                )
                failed.append(city)
                continue

     
            try:
                response = fetch_weather_for_city(
                    session,
                    coords["latitude"],
                    coords["longitude"],
                    date_range["start_date"],
                    date_range["end_date"],
                )

                if response.status_code == 429:
                    print(
                        f"Could not fetch {city} ({weather_path.name}): "
                        "API rate limit reached (429). Moving to next city."
                    )
                    failed.append(city)
                elif response.status_code != 200:
                    print(
                        f"Could not fetch {city} ({weather_path.name}): "
                        f"HTTP {response.status_code} response. Moving to next city."
                    )
                    failed.append(city)
                else:
                    result = response.json()
                    rows = filter_needed_dates(
                        result["daily"], needed_dates_by_city[city]
                    )
                    with weather_path.open("w", encoding="utf-8") as f:
                        json.dump(rows, f, indent=2, ensure_ascii=False)
                    print(f"Saved {weather_path.name} ({len(rows)} days)")
                    saved += 1

            except requests.Timeout:
                print(
                    f"Could not fetch {city} ({weather_path.name}): "
                    "request timed out (no response). Moving to next city."
                )
                failed.append(city)
            except requests.ConnectionError:
                print(
                    f"Could not fetch {city} ({weather_path.name}): "
                    "connection failed. Moving to next city."
                )
                failed.append(city)
            except (requests.RequestException, KeyError, ValueError) as e:
                print(
                    f"Could not fetch {city} ({weather_path.name}): "
                    f"unexpected error ({e}). Moving to next city."
                )
                failed.append(city)

            # Runs only after an actual API call (skipped files bypass this)
            time.sleep(5)

    print(f"\nDone: {saved} saved, {skipped} skipped, {len(failed)} failed.")
    if failed:
        print("Cities to retry later:", failed)


if __name__ == "__main__":
    extract_weather()