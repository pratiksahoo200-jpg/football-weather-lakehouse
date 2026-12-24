import json
import time
from pathlib import Path
import requests

try:
    from .team_city_map import TEAM_CITY_MAP
except ImportError:
    from team_city_map import TEAM_CITY_MAP

OUTPUT_PATH = Path("include/football/geocoding/city_coordinates.json")

CITY_OVERRIDES = {
    "Venice": {"city": "Venice", "latitude": 45.4408, "longitude": 12.3155},
    "Palma de Mallorca": {
        "city": "Palma de Mallorca",
        "latitude": 39.5696,
        "longitude": 2.6502,
    },
    "San Sebastián": {
        "city": "San Sebastián",
        "latitude": 43.3183,
        "longitude": -1.9812,
    },
    "Villarreal": {"city": "Villarreal", "latitude": 39.93778, "longitude": -0.10139},
}

# i put this here because geocoding api is not returning the correct coordinates for these cities,
# so we need to override them with the correct coordinates.


def load_teams(file_path=Path("include/football/raw")):
    teams = set()
    for file in Path(file_path).glob("*.json"):
        with file.open("r", encoding="utf-8") as f:
            data = json.load(f)
        for match in data["matches"]:
            teams.add(match["team1"])
            teams.add(match["team2"])

    teams = sorted(teams)
    print(f"Total unique teams: {len(teams)}")
    print(teams)
    return teams


def get_unique_cities(teams):
    cities = set()
    for team in teams:
        city = TEAM_CITY_MAP.get(team)
        if city is not None:
            cities.add(city)
        else:
            raise ValueError(f"City for team '{team}' not found in TEAM_CITY_MAP.")
    return cities


def geocode_city(city_name, session, max_retries=3):
     # Check if the city has an override
    if city_name in CITY_OVERRIDES:
        return CITY_OVERRIDES[city_name]

    url = "https://geocoding-api.open-meteo.com/v1/search"
    last_error = None
    for attempt in range(1, max_retries + 1):
        try:
            response = session.get(
                url,
                params={"name": city_name, "count": 1},
                timeout=(20, 30)
            )
            response.raise_for_status()
            data = response.json()
            if data.get("results"):
                result = data["results"][0]
                return {
                    "city": city_name,
                    "latitude": result["latitude"],
                    "longitude": result["longitude"],
                }
            return {"city": city_name, "latitude": None, "longitude": None}
        except requests.RequestException as e:
            last_error = e
            wait_sec = 3 * attempt
            print(f"  Attempt {attempt}/{max_retries} failed for {city_name}: {e}")
            if attempt < max_retries:
                print(f"  Retrying in {wait_sec}s...")
                time.sleep(wait_sec)

    raise RuntimeError(
        f"Failed to geocode {city_name} after {max_retries} attempts: {last_error}"
    )


def build_city_coordinates(cities, output_path=OUTPUT_PATH):
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    city_coordinates = {}
    if output_path.exists():
        with output_path.open("r", encoding="utf-8") as f:
            city_coordinates = json.load(f)

    with requests.Session() as session:
        for city in sorted(cities):
            existing = city_coordinates.get(city)
            if (
                existing
                and existing.get("latitude") is not None
                and existing.get("longitude") is not None
            ):
                print(f"Already geocoded, skipping: {city}")
                continue

            geocoded_info = geocode_city(city, session)
            city_coordinates[city] = geocoded_info
            print(f"Geocoded {city}: {geocoded_info}")

            with output_path.open("w", encoding="utf-8") as f:
                json.dump(city_coordinates, f, indent=2, ensure_ascii=False)

            time.sleep(0.3)

    return city_coordinates


def find_city_date(file_path=Path("include/football/raw")):
    """Return the unique home-city and match-date combinations in raw data."""
    city_dates = set()
    for file in Path(file_path).glob("*.json"):
        with file.open("r", encoding="utf-8") as f:
            data = json.load(f)
        for match in data["matches"]:
            city = TEAM_CITY_MAP.get(match["team1"])
            date = match["date"]
            if city is not None:
                city_dates.add((city, date))
            else:
                raise ValueError(
                    f"City for team '{match['team1']}' not found in TEAM_CITY_MAP."
                )

    print(f"Total unique city-date combinations: {len(city_dates)}")
    print("Sample city-date combinations:", sorted(city_dates)[:10])
    return city_dates


def extract_geocoding():
    find_city_date()
    teams = load_teams()
    cities = get_unique_cities(teams)
    print(f"Total unique cities: {len(cities)}")

    return build_city_coordinates(cities)


if __name__ == "__main__":
    extract_geocoding()