import os
import logging


def configure_logger():
    logger = logging.getLogger()
    logger.setLevel(logging.ERROR)
    return logger


def get_required_env(name):
    return os.environ[name]


def get_api_config(iso):
    return {
        "timeout": int(os.environ.get("API_TIMEOUT")),
        "request_interval": float(os.environ.get("API_REQUEST_INTERVAL_SECONDS")),
        "max_retries": int(os.environ.get("API_MAX_RETRIES")),
        "retry_delay": float(os.environ.get("API_RETRY_DELAY_SECONDS")),
        "retry_backoff": float(os.environ.get("API_RETRY_BACKOFF")),
        "max_pages": int(os.environ.get("API_MAX_PAGES")),
        "iso": iso,
        "latest_freshness_hours": float(
            os.environ.get("API_LATEST_FRESHNESS_HOURS", "24")
        ),
    }
