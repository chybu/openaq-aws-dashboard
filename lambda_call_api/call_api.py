import json
import urllib.error
from datetime import datetime, timedelta, timezone

from openaq_client import OpenAQClient
from records import build_location_record, build_measurement_records, build_sensor_records


def format_openaq_datetime(value):
    return value.isoformat().replace("+00:00", "Z")


def build_latest_query_params(config):
    freshness_hours = config["latest_freshness_hours"]

    if freshness_hours <= 0:
        raise ValueError("API_LATEST_FRESHNESS_HOURS must be greater than 0")

    datetime_min = datetime.now(timezone.utc) - timedelta(hours=freshness_hours)
    return {"datetime_min": format_openaq_datetime(datetime_min)}


def call_external_api(credentials, logger, config):
    """
    Call OpenAQ API and return JSONL-ready records for locations, sensors,
    and measurements for all locations in the configured ISO country.
    """
    try:
        iso = config["iso"]
        latest_params = build_latest_query_params(config)

        client = OpenAQClient(credentials, config, logger)

        locations_jsonl_records = []
        sensors_jsonl_records = []
        measurements_jsonl_records = []

        locations = list(client.paginate("/locations", {"iso": iso}))

        for loc in locations:
            locations_jsonl_records.append(build_location_record(loc))
            sensor_records = build_sensor_records(loc)
            sensors_jsonl_records.extend(sensor_records)

            latest = client.get(f"/locations/{loc['id']}/latest", latest_params)
            measurements_jsonl_records.extend(build_measurement_records(latest))

        api_data = {
            "locations": locations_jsonl_records,
            "sensors": sensors_jsonl_records,
            "measurements": measurements_jsonl_records,
        }

        return api_data

    except urllib.error.URLError as e:
        logger.error(f"API request failed: {str(e)}")
        raise
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse API response as JSON: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error in API call: {str(e)}")
        raise
