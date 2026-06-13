def build_location_record(loc):
    country = loc.get("country") or {}
    coordinates = loc.get("coordinates") or {}
    provider = loc.get("provider") or {}
    owner = loc.get("owner") or {}

    return {
        "location_id": loc.get("id"),
        "name": loc.get("name"),
        "locality": loc.get("locality"),
        "timezone": loc.get("timezone"),
        "country_id": country.get("id"),
        "country_code": country.get("code"),
        "country_name": country.get("name"),
        "latitude": coordinates.get("latitude"),
        "longitude": coordinates.get("longitude"),
        "is_mobile": loc.get("isMobile"),
        "is_monitor": loc.get("isMonitor"),
        "provider_id": provider.get("id"),
        "provider_name": provider.get("name"),
        "owner_id": owner.get("id"),
        "owner_name": owner.get("name"),
        "datetime_first": loc.get("datetimeFirst"),
        "datetime_last": loc.get("datetimeLast"),
    }


def build_sensor_records(loc):
    records = []
    location_id = loc.get("id")

    for sensor in loc.get("sensors", []):
        parameter = sensor.get("parameter") or {}
        records.append(
            {
                "location_id": location_id,
                "sensor_id": sensor.get("id"),
                "sensor_name": sensor.get("name"),
                "parameter_id": parameter.get("id"),
                "parameter_name": parameter.get("name"),
                "parameter_units": parameter.get("units"),
                "parameter_display_name": parameter.get("displayName"),
            }
        )

    return records


def build_measurement_records(latest):
    records = []

    for result in latest.get("results", []):
        measurement_datetime = result.get("datetime") or {}
        measurement_coordinates = result.get("coordinates") or {}

        records.append(
            {
                "location_id": result.get("locationsId"),
                "sensor_id": result.get("sensorsId"),
                "datetime_utc": measurement_datetime.get("utc"),
                "datetime_local": measurement_datetime.get("local"),
                "value": result.get("value"),
                "latitude": measurement_coordinates.get("latitude"),
                "longitude": measurement_coordinates.get("longitude"),
            }
        )

    return records
