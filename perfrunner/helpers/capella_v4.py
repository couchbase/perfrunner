import base64
import json
import os
import threading
import time
from collections import Counter, deque

import requests
from capella.lib.APIRequests import APIRequests

from logger import logger
from perfrunner.helpers.misc import my_public_ip
from perfrunner.utils.terraform import ControlPlaneManager


class CapellaV4Client(APIRequests):
    """Capella library client for the public v4 API, with a key pool and rate-limit pacing."""

    def __init__(self, base_url: str, tokens: list[str], rate_per_min: int = 100):
        super().__init__(base_url.rstrip("/"), token=tokens[0])
        self.internal_url = self.API_BASE_URL
        self.tokens = tokens
        self._lock = threading.Lock()
        self._next = 0
        self.status_counts: Counter = Counter()
        self.per_key = [0] * len(tokens)
        self.capacity = max(1, int(rate_per_min * len(tokens) * 0.9))
        self._sent: deque = deque()
        self._blocked_until = 0.0
        self.waited_s = 0.0
        self._logged_429 = False

    def wait_for_budget(self, n: int = 1) -> float:
        """Sleep until `n` more requests fit in the last-60 s budget (untimed pacing)."""
        n = min(max(1, n), self.capacity)
        waited = 0.0
        while True:
            with self._lock:
                now = time.time()
                while self._sent and now - self._sent[0] >= 60:
                    self._sent.popleft()
                blocked = self._blocked_until - now
                if blocked <= 0 and len(self._sent) + n <= self.capacity:
                    break
                wait = blocked if blocked > 0 else 60 - (now - self._sent[0]) + 0.05
            time.sleep(max(0.05, wait))
            waited += max(0.05, wait)
        with self._lock:
            self.waited_s += waited
        return waited

    def _token(self) -> str:
        with self._lock:
            idx = self._next % len(self.tokens)
            token = self.tokens[idx]
            self.per_key[idx] += 1
            self._next += 1
        return token

    def do_internal_request(self, url: str, method: str = "GET", params=None):
        hdrs = {
            "Authorization": f"Bearer {self._token()}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        with self._lock:
            self._sent.append(time.time())
        resp = self._urllib_request(url, method, headers=hdrs, params=params, timeout=60)
        if resp is None:
            raise requests.ConnectionError(f"v4 API: no response for {method} {url}")
        with self._lock:
            self.status_counts[resp.status_code] += 1
        if resp.status_code == 429:
            self._note_429(resp)
        return resp

    def _note_429(self, resp) -> None:
        """Honour Retry-After, and log the limit headers once (to learn the real limit)."""
        headers = getattr(resp, "headers", {}) or {}
        raw = headers.get("retryAfter") or headers.get("Retry-After")
        try:
            retry = max(1.0, float(raw))
        except (TypeError, ValueError):
            retry = 60.0
        with self._lock:
            self._blocked_until = max(self._blocked_until, time.time() + retry)
            first = not self._logged_429
            self._logged_429 = True
        if first:
            limit_headers = {k: v for k, v in headers.items()
                             if "retry" in k.lower() or "ratelimit" in k.lower()}
            logger.warning(f"v4 API: first 429 (rate limit); retry after {retry:g}s; "
                           f"limit headers: {limit_headers}")

    def status_summary(self) -> str:
        with self._lock:
            codes = ", ".join(f"{k} x {v}" for k, v in sorted(self.status_counts.items()))
            per_key = ", ".join(f"key {i + 1}: {c}" for i, c in enumerate(self.per_key))
            return (f"{codes}; paced {self.waited_s:.0f}s for the rate limit; requests per "
                    f"key: {per_key}")


def connect_v4_client(base: str, probe: str,
                      rate_per_min: int) -> tuple[CapellaV4Client, str, bool]:
    """Return a client with a token that passes `probe`, its source, and if it is a token pool."""
    candidates: list[tuple[str, list[str]]] = []
    pool = [t.strip() for t in os.getenv("CBC_V4_API_TOKENS", "").split(",") if t.strip()]
    if pool:
        candidates.append((f"CBC_V4_API_TOKENS ({len(pool)} tokens)", pool))
    elif os.getenv("CBC_V4_API_TOKEN"):
        candidates.append(("CBC_V4_API_TOKEN", [os.getenv("CBC_V4_API_TOKEN")]))
    keys = ControlPlaneManager.get_api_keys()
    if keys:
        access, secret = keys
        candidates.append(("run API key secret", [secret]))
        token = base64.b64encode(f"{access}:{secret}".encode()).decode()
        candidates.append(("run API key id:secret", [token]))
    tried = []
    for name, tokens in candidates:
        client = CapellaV4Client(base, tokens, rate_per_min=rate_per_min)
        try:
            code = client.do_internal_request(probe).status_code
        except requests.RequestException as err:
            code = f"error {type(err).__name__}"
        tried.append(f"{name} -> {code}")
        if code == 200:
            return client, name, bool(pool)
    logger.interrupt(
        f"v4 API: no usable token for {probe} ({'; '.join(tried) or 'no token found'}). "
        "401/403 = wrong key or the key's allowed IPs do not include this host."
    )


def api_error_text(resp) -> str:
    """Short reason from an API error response (error fields only, never the raw body)."""
    try:
        data = resp.json()
    except ValueError:
        return "no error details"
    if not isinstance(data, dict):
        return "no error details"
    parts = [f"{k}={data[k]}" for k in ("code", "message", "hint") if data.get(k) not in (None, "")]
    return "; ".join(parts)[:200] or "no error details"


def add_temp_api_keys(client: CapellaV4Client, org: str, count: int, probe: str,
                      rate_per_min: int, created: dict, name_prefix: str,
                      description: str) -> CapellaV4Client:
    """Create `count` temporary API keys (id -> name in `created`); return a client using all."""
    keys_url = f"{client.internal_url}/v4/organizations/{org}/apikeys"
    try:
        ip = my_public_ip()
    except (Exception, SystemExit) as err:
        logger.warning(f"v4 API: no public IP for extra keys ({err}); using 1 key")
        return client
    stamp = os.getenv("BUILD_TAG") or str(int(time.time()))
    tokens = list(client.tokens)
    for i in range(1, count + 1):
        body = {
            "name": f"{name_prefix}-{stamp}-{i}",
            "description": description,
            "organizationRoles": ["organizationOwner"],
            "expiry": 1,
            "allowedCIDRs": [f"{ip}/32"],
        }
        client.wait_for_budget(2)
        try:
            resp = client.do_internal_request(keys_url, method="POST", params=json.dumps(body))
            data = resp.json() if resp.status_code in (200, 201) else {}
        except (requests.RequestException, ValueError) as err:
            logger.warning(f"v4 API: creating extra key {i} failed ({type(err).__name__}); "
                           f"continuing with {len(tokens)} key(s)")
            break
        if resp.status_code not in (200, 201):
            logger.warning(f"v4 API: creating extra key {i} returned HTTP {resp.status_code} "
                           f"({api_error_text(resp)}); continuing with {len(tokens)} key(s)")
            break
        key_id = data.get("id")
        created[key_id] = body["name"]
        token = data.get("token")
        logger.info(f"v4 API: extra key {i}/{count} created: name={body['name']} "
                    f"role=organizationOwner expiry=1 day (POST HTTP {resp.status_code})")
        ok = False
        code = None
        for _ in range(5):
            try:
                code = CapellaV4Client(client.internal_url, [token]).do_internal_request(
                    probe).status_code
            except requests.RequestException as err:
                code = f"error {type(err).__name__}"
            if code == 200:
                ok = True
                break
            time.sleep(3)
        if ok:
            tokens.append(token)
            logger.info(f"v4 API: extra key {i}/{count} checked: probe GET -> 200, "
                        "added to the pool")
        else:
            logger.warning(f"v4 API: extra key {i}/{count} not usable (probe HTTP {code}); "
                           "skipped (still deleted at teardown)")
    if len(tokens) == len(client.tokens):
        return client
    logger.info(f"v4 API: key pool ready: run's key + {len(tokens) - len(client.tokens)} "
                f"temporary key(s) = {len(tokens)} keys (allowed from this host only, "
                "1-day expiry, deleted at teardown)")
    pooled = CapellaV4Client(client.internal_url, tokens, rate_per_min=rate_per_min)
    pooled._sent.extend(client._sent)
    pooled.status_counts.update(client.status_counts)
    return pooled


def delete_temp_api_keys(client: CapellaV4Client, org: str, created: dict) -> None:
    """Delete the temporary keys in `created` (id -> name) with the client's first key."""
    if not any(created):
        return
    deleter = CapellaV4Client(client.internal_url, [client.tokens[0]])
    left = []
    for key_id, name in created.items():
        if not key_id:
            continue
        url = f"{client.internal_url}/v4/organizations/{org}/apikeys/{key_id}"
        try:
            deleter.wait_for_budget(1)
            code = deleter.do_internal_request(url, method="DELETE").status_code
        except Exception as err:
            code = f"error {type(err).__name__}"
        if code not in (200, 202, 204):
            code_txt = f"HTTP {code}" if isinstance(code, int) else code
            left.append(f"{name} ({code_txt})")
            logger.warning(f"v4 API: temporary key {name} delete FAILED ({code_txt})")
        else:
            logger.info(f"v4 API: temporary key {name} deleted (DELETE HTTP {code})")
    deleted = len([k for k in created if k])
    created.clear()
    if left:
        logger.warning(f"v4 API: could not delete temporary keys {left}; they expire in "
                       "1 day, or delete them in Settings -> API Keys")
    else:
        logger.info(f"v4 API: deleted all {deleted} temporary API key(s)")
