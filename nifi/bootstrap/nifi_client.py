"""NiFi API client utilities."""

from __future__ import annotations

from typing import Any

import requests
import urllib3
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class NifiClient:
    """Thin API client wrapper for NiFi REST operations."""

    def __init__(self, api_url: str, username: str, password: str, verify_tls: bool):
        self.api_url = api_url.rstrip("/")
        self.username = username
        self.password = password
        self.session = requests.Session()
        self.session.verify = verify_tls

        retry = Retry(
            total=5,
            connect=5,
            read=5,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET", "POST", "PUT", "DELETE"),
        )
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)

        if not verify_tls:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    def authenticate(self):
        """Request JWT token from NiFi and store it on the shared session."""
        response = self.session.post(
            f"{self.api_url}/access/token",
            data={"username": self.username, "password": self.password},
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=10,
        )
        response.raise_for_status()
        token = response.text.strip()
        if not token:
            raise RuntimeError("Received empty auth token from NiFi")
        self.session.headers.update({"Authorization": f"Bearer {token}"})

    def request_json(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Execute a NiFi API request and parse JSON response when present."""
        response = self.session.request(
            method=method,
            url=f"{self.api_url}{path}",
            json=payload,
            params=params,
            timeout=20,
        )
        response.raise_for_status()
        if response.text.strip():
            return response.json()
        return {}

    def request_json_with_fallback(
        self,
        method: str,
        paths: list[str],
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Try multiple endpoint paths to support NiFi API path differences."""
        last_error: Exception | None = None
        for path in paths:
            try:
                return self.request_json(method=method, path=path, payload=payload)
            except requests.HTTPError as exc:
                if exc.response is not None and exc.response.status_code == 404:
                    last_error = exc
                    continue
                raise
        if last_error is not None:
            raise last_error
        raise RuntimeError("No API paths provided for fallback request")
