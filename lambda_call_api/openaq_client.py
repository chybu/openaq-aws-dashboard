import json
import time
import urllib.error
import urllib.parse
import urllib.request


class OpenAQClient:
    def __init__(self, credentials, config, logger):
        self.base_url = credentials["base_url"].rstrip("/")
        self.api_key = credentials["api_key"]
        self.timeout = config["timeout"]
        self.request_interval = config["request_interval"]
        self.max_retries = config["max_retries"]
        self.retry_delay = config["retry_delay"]
        self.retry_backoff = config["retry_backoff"]
        self.max_pages = config["max_pages"]
        self.logger = logger
        self.headers = {"X-API-Key": self.api_key} if self.api_key else {}

    def wait_between_requests(self):
        if self.request_interval > 0:
            time.sleep(self.request_interval)

    def should_retry_api_error(self, error):
        if isinstance(error, urllib.error.HTTPError):
            return error.code == 429 or 500 <= error.code < 600

        return isinstance(error, urllib.error.URLError)

    def get(self, path, params=None):
        query_string = f"?{urllib.parse.urlencode(params)}" if params else ""
        url = self.base_url + path + query_string

        for attempt in range(self.max_retries + 1):
            try:
                self.wait_between_requests()
                request = urllib.request.Request(url, headers=self.headers)

                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    response_body = response.read().decode("utf-8")
                    return json.loads(response_body)

            except (urllib.error.HTTPError, urllib.error.URLError) as e:
                if attempt >= self.max_retries or not self.should_retry_api_error(e):
                    raise

                sleep_seconds = self.retry_delay * (self.retry_backoff ** attempt)
                time.sleep(sleep_seconds)

        raise RuntimeError(f"API request failed after retries: {path}")

    def paginate(self, path, params=None):
        params = params or {}
        page = 1

        while True:
            data = self.get(path, {**params, "page": page})
            results = data.get("results", [])

            if not results:
                break

            yield from results

            if self.max_pages > 0 and page >= self.max_pages:
                break

            page += 1
