#!/usr/bin/env python3
"""
HTX (Huobi) account / exchange activity → Coralogix Logs API.

Polls private history endpoints for the last N minutes and ships events to:
  POST https://ingress.<domain>/logs/v1/singles

Default sources (read permission only):
  GET /v1/query/deposit-withdraw   (type=deposit)
  GET /v1/query/deposit-withdraw   (type=withdraw)
  GET /v1/account/history          (transact-types=transfer)
  GET /v1/api/c2c/order/history

Optional:
  GET /v1/order/matchresults
  GET /v1/order/history

Usage:
  cp .env.example .env
  pip install -r requirements.txt
  python ship_htx_to_coralogix.py --once --lookback-minutes 5   # cron
  python ship_htx_to_coralogix.py                               # loop

API key needs Read only. Do not enable trade or withdraw.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Set
from urllib.parse import quote, urlparse

import requests
from dotenv import load_dotenv

LOGGER = logging.getLogger("htx-coralogix")

SEEN_ID_LIMIT = 4000
OVERLAP_SECONDS = 2
PAGE_SIZE = 500
HISTORY_PAGE_SIZE = 500
HOUR_MS = 60 * 60 * 1000
DAY_MS = 24 * HOUR_MS

SOURCE_MAX_WINDOW_MS = {
    "deposit": 30 * DAY_MS,
    "withdraw": 30 * DAY_MS,
    "transfer": HOUR_MS - 1000,
    "c2c": 90 * DAY_MS - 1000,
    "trade": 48 * HOUR_MS - 1000,
    "order": 48 * HOUR_MS - 1000,
}

C2C_PAGE_SIZE = 100

DEFAULT_SOURCES = ["deposit", "withdraw", "transfer", "c2c"]
OPTIONAL_SOURCES = {"trade", "order"}
KNOWN_SOURCES = set(DEFAULT_SOURCES) | OPTIONAL_SOURCES
DEFAULT_ACCOUNT_TYPES = ["spot"]

DEPOSIT_STATE_SEVERITY = {
    "unknown": 4,
    "confirming": 4,
    "confirmed": 3,
    "safe": 3,
    "orphan": 5,
}
WITHDRAW_STATE_SEVERITY = {
    "verifying": 4,
    "failed": 5,
    "submitted": 4,
    "reexamine": 4,
    "canceled": 4,
    "pass": 3,
    "reject": 5,
    "pre-transfer": 4,
    "wallet-transfer": 4,
    "wallet-reject": 5,
    "confirmed": 3,
    "confirm-error": 5,
    "repealed": 5,
    "risk-action-fail": 5,
    "risk-action-timeout": 5,
}
ORDER_STATE_SEVERITY = {
    "submitted": 3,
    "partial-filled": 3,
    "filled": 3,
    "partial-canceled": 4,
    "canceled": 4,
    "cancelling": 4,
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_ms() -> int:
    return int(utc_now().timestamp() * 1000)


def parse_ts_to_ms(value: Any) -> Optional[int]:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        if value < 10_000_000_000:
            return int(value * 1000)
        if value > 10_000_000_000_000:
            return int(value / 1_000_000)
        return int(value)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.isdigit():
        return parse_ts_to_ms(int(text))
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def ms_to_iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def env_csv(name: str, default: Optional[List[str]] = None) -> List[str]:
    raw = os.getenv(name, "").strip()
    if not raw:
        return list(default or [])
    return [part.strip() for part in raw.split(",") if part.strip()]


def require_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise SystemExit(f"Missing required environment variable: {name}")
    return value


def event_get(event: Dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in event and event[key] not in (None, ""):
            return event[key]
    return None


def event_timestamp_ms(event: Dict[str, Any]) -> Optional[int]:
    return parse_ts_to_ms(
        event_get(
            event,
            "created-at",
            "updated-at",
            "transact-time",
            "finished-at",
            "createTime",
            "createdAt",
            "updatedAt",
            "timestamp",
            "time",
        )
    )


def event_id_for(source: str, event: Dict[str, Any]) -> str:
    if event.get("cx_event_id"):
        return str(event["cx_event_id"])
    if source == "deposit":
        return str(event_get(event, "id", "tx-hash", "txHash") or "")
    if source == "withdraw":
        return str(event_get(event, "id", "tx-hash", "txHash") or "")
    if source == "transfer":
        return str(event_get(event, "record-id", "recordId", "id") or "")
    if source == "c2c":
        return str(event_get(event, "orderId", "order-id", "id", "query_id") or "")
    if source == "trade":
        trade_id = event_get(event, "trade-id", "tradeId", "id")
        symbol = event_get(event, "symbol") or ""
        return f"{symbol}:{trade_id}" if trade_id is not None else ""
    if source == "order":
        order_id = event_get(event, "id", "order-id", "orderId")
        updated = event_get(event, "finished-at", "created-at", "updated-at")
        if order_id is None:
            return ""
        return f"{event_get(event, 'symbol') or ''}:{order_id}:{updated}"
    return str(event_get(event, "id") or "")


def normalize_source(value: Any) -> str:
    text = str(value or "").strip().lower()
    for prefix in ("htx_", "htx-", "huobi_", "huobi-"):
        if text.startswith(prefix):
            return text[len(prefix) :]
    return text


def map_severity(source: str, event: Dict[str, Any]) -> int:
    kind = normalize_source(source) or normalize_source(event.get("event_source"))
    state = str(event_get(event, "state", "status") or "").lower()
    if kind == "deposit":
        return DEPOSIT_STATE_SEVERITY.get(state, 3)
    if kind == "withdraw":
        return WITHDRAW_STATE_SEVERITY.get(state, 4)
    if kind == "order":
        return ORDER_STATE_SEVERITY.get(state, 3)
    if kind == "c2c":
        if state in {"failed", "appeal", "appealing", "rejected"}:
            return 5
        if state in {"canceled", "cancelled", "pending", "unpaid"}:
            return 4
        return 3
    if kind == "transfer":
        amount = event_get(event, "transact-amt", "transactAmt")
        try:
            if amount is not None and float(amount) < 0:
                return 3
        except (TypeError, ValueError):
            pass
    return 3


class StateStore:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.data: Dict[str, Any] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            loaded = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                self.data.update(loaded)
        except (OSError, json.JSONDecodeError) as exc:
            LOGGER.warning("Could not load state file %s: %s", self.path, exc)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(self.data, indent=2, sort_keys=True), encoding="utf-8")
        tmp.replace(self.path)

    def _bucket(self, key: str) -> Dict[str, Any]:
        bucket = self.data.get(key)
        if not isinstance(bucket, dict):
            bucket = {"seen_ids": [], "last_time_ms": None}
            self.data[key] = bucket
        bucket.setdefault("seen_ids", [])
        bucket.setdefault("last_time_ms", None)
        return bucket

    def get_seen_ids(self, key: str) -> Set[str]:
        return {str(x) for x in (self._bucket(key).get("seen_ids") or [])}

    def get_last_time_ms(self, key: str) -> Optional[int]:
        value = self._bucket(key).get("last_time_ms")
        return int(value) if value is not None else None

    def update(self, key: str, event_ids: Iterable[str], last_time_ms: Optional[int]) -> None:
        bucket = self._bucket(key)
        merged = list(dict.fromkeys(list(event_ids) + list(bucket.get("seen_ids") or [])))
        bucket["seen_ids"] = merged[:SEEN_ID_LIMIT]
        if last_time_ms is not None:
            prev = bucket.get("last_time_ms")
            bucket["last_time_ms"] = (
                max(int(prev), last_time_ms) if prev is not None else last_time_ms
            )


def percent_encode(value: Any) -> str:
    return quote(str(value), safe="")


class HtxClient:
    def __init__(
        self,
        api_key: str,
        api_secret: str,
        base_url: str,
        *,
        timeout: float = 60.0,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.api_key = api_key
        self.api_secret = api_secret.encode("utf-8")
        self.base_url = base_url.rstrip("/")
        parsed = urlparse(self.base_url)
        self.host = (parsed.hostname or "api.huobi.pro").lower()
        self.timeout = timeout
        self.session = session or requests.Session()
        self.time_offset_ms = 0

    def sync_time(self) -> None:
        payload = self._request("GET", "/v1/common/timestamp", signed=False)
        server_ms = payload.get("data") if isinstance(payload, dict) else None
        if server_ms is None:
            LOGGER.warning("Could not sync HTX server time")
            return
        self.time_offset_ms = int(server_ms) - utc_now_ms()
        LOGGER.debug("HTX time offset=%sms", self.time_offset_ms)

    def _timestamp(self) -> str:
        synced = datetime.fromtimestamp(
            (utc_now_ms() + self.time_offset_ms) / 1000, tz=timezone.utc
        )
        return synced.strftime("%Y-%m-%dT%H:%M:%S")

    def _sign(self, method: str, path: str, params: Dict[str, Any]) -> str:
        encoded = "&".join(
            f"{percent_encode(key)}={percent_encode(params[key])}"
            for key in sorted(params.keys())
        )
        payload = f"{method.upper()}\n{self.host}\n{path}\n{encoded}"
        digest = hmac.new(self.api_secret, payload.encode("utf-8"), hashlib.sha256).digest()
        return base64.b64encode(digest).decode("utf-8")

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        signed: bool = True,
        max_retries: int = 6,
    ) -> Dict[str, Any]:
        last_error: Optional[Exception] = None
        for attempt in range(max_retries):
            query: Dict[str, Any] = {}
            if params:
                query.update({k: v for k, v in params.items() if v is not None and v != ""})
            if signed:
                query["AccessKeyId"] = self.api_key
                query["SignatureMethod"] = "HmacSHA256"
                query["SignatureVersion"] = "2"
                query["Timestamp"] = self._timestamp()
                query["Signature"] = self._sign(method, path, query)

            encoded = "&".join(
                f"{percent_encode(key)}={percent_encode(query[key])}"
                for key in query
            )
            url = f"{self.base_url}{path}"
            if encoded:
                url = f"{url}?{encoded}"

            headers = {"Accept": "application/json", "Content-Type": "application/json"}
            try:
                resp = self.session.request(method, url, headers=headers, timeout=self.timeout)
            except requests.RequestException as exc:
                last_error = exc
                sleep_for = min(2**attempt, 30)
                LOGGER.warning("Request error (%s); retrying in %ss", exc, sleep_for)
                time.sleep(sleep_for)
                continue

            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                try:
                    sleep_for = max(1, int(float(retry_after))) if retry_after else min(2**attempt, 60)
                except ValueError:
                    sleep_for = min(2**attempt, 60)
                LOGGER.warning("Rate limited by HTX; sleeping %ss", sleep_for)
                time.sleep(sleep_for)
                continue

            if resp.status_code >= 500:
                sleep_for = min(2**attempt, 30)
                LOGGER.warning("HTX %s on %s; retrying in %ss", resp.status_code, path, sleep_for)
                time.sleep(sleep_for)
                continue

            try:
                body = resp.json() if resp.content else {}
            except ValueError:
                body = {"raw": resp.text[:500]}

            err_code = ""
            if isinstance(body, dict):
                err_code = str(body.get("err-code") or body.get("errCode") or body.get("code") or "")
            if err_code in {"api-timestamp-invalid", "gateway-internal-error"} and attempt < max_retries - 1:
                LOGGER.warning("Timestamp rejected by HTX; resyncing clock")
                try:
                    self.sync_time()
                except Exception:
                    LOGGER.exception("Clock resync failed")
                time.sleep(1)
                continue

            if not resp.ok or self._is_error_body(body):
                raise RuntimeError(self._format_api_error(path, resp.status_code, body, resp.text))
            return body if isinstance(body, dict) else {"data": body}

        raise RuntimeError(f"HTX API failed after retries for {path}: {last_error}")

    @staticmethod
    def _is_error_body(body: Any) -> bool:
        if not isinstance(body, dict):
            return False
        if body.get("status") == "error":
            return True
        code = body.get("code")
        if code is None:
            return False
        try:
            return int(code) not in (0, 200)
        except (TypeError, ValueError):
            return str(code).lower() not in {"ok", "200", "0"}

    @staticmethod
    def _format_api_error(path: str, status: int, body: Any, text: str) -> str:
        code = None
        msg = None
        if isinstance(body, dict):
            code = body.get("err-code") or body.get("errCode") or body.get("code")
            msg = body.get("err-msg") or body.get("errMsg") or body.get("message")
        hint = ""
        if str(code) in {"api-signature-not-valid", "api-key-not-found", "invalid-signature"}:
            hint = " Check HTX_API_KEY / HTX_API_SECRET."
        elif str(code) in {"api-key-access-denied", "api-unauthorized"}:
            hint = " API key is missing Read permission, or this host IP is not allowlisted."
        elif str(code) in {"api-timestamp-invalid"}:
            hint = " Host clock is out of sync. Enable NTP."
        detail = f" err-code={code} err-msg={msg}" if code is not None else f" {text[:400]}"
        return f"HTX API error {status} for {path}:{detail}.{hint}"

    def list_accounts(self) -> List[Dict[str, Any]]:
        payload = self._request("GET", "/v1/account/accounts")
        rows = payload.get("data") if isinstance(payload, dict) else None
        return [row for row in (rows or []) if isinstance(row, dict)]

    def fetch_deposit_withdraw(self, kind: str, start_ms: int, end_ms: int) -> List[Dict[str, Any]]:
        events: List[Dict[str, Any]] = []
        cursor: Optional[str] = None
        while True:
            params: Dict[str, Any] = {"type": kind, "size": PAGE_SIZE, "direct": "next"}
            if cursor:
                params["from"] = cursor
            payload = self._request("GET", "/v1/query/deposit-withdraw", params=params)
            rows = payload.get("data") if isinstance(payload, dict) else None
            page = [row for row in (rows or []) if isinstance(row, dict)]
            if not page:
                break
            oldest_ms: Optional[int] = None
            for row in page:
                created = parse_ts_to_ms(event_get(row, "created-at", "updated-at"))
                if created is None:
                    events.append(row)
                    continue
                oldest_ms = created if oldest_ms is None else min(oldest_ms, created)
                if start_ms <= created <= end_ms:
                    events.append(row)
            if oldest_ms is not None and oldest_ms < start_ms:
                break
            if len(page) < PAGE_SIZE:
                break
            next_from = event_get(page[-1], "id")
            if next_from is None or str(next_from) == str(cursor):
                break
            cursor = str(next_from)
        return events

    def fetch_deposits(self, start_ms: int, end_ms: int) -> List[Dict[str, Any]]:
        return self.fetch_deposit_withdraw("deposit", start_ms, end_ms)

    def fetch_withdrawals(self, start_ms: int, end_ms: int) -> List[Dict[str, Any]]:
        return self.fetch_deposit_withdraw("withdraw", start_ms, end_ms)

    def fetch_transfers(self, account_id: str, start_ms: int, end_ms: int) -> List[Dict[str, Any]]:
        events: List[Dict[str, Any]] = []
        from_id: Optional[int] = None
        while True:
            params: Dict[str, Any] = {
                "account-id": account_id,
                "transact-types": "transfer",
                "start-time": start_ms,
                "end-time": end_ms,
                "sort": "desc",
                "size": HISTORY_PAGE_SIZE,
            }
            if from_id is not None:
                params["from-id"] = from_id
            payload = self._request("GET", "/v1/account/history", params=params)
            rows = payload.get("data") if isinstance(payload, dict) else None
            page = [row for row in (rows or []) if isinstance(row, dict)]
            events.extend(page)
            next_id = payload.get("next-id") if isinstance(payload, dict) else None
            if next_id is None or not page:
                break
            from_id = int(next_id)
        return events

    def fetch_trades(self, symbol: str, start_ms: int, end_ms: int) -> List[Dict[str, Any]]:
        events: List[Dict[str, Any]] = []
        cursor: Optional[str] = None
        while True:
            params: Dict[str, Any] = {
                "symbol": symbol,
                "start-time": start_ms,
                "end-time": end_ms,
                "direct": "next",
                "size": PAGE_SIZE,
            }
            if cursor:
                params["from"] = cursor
            payload = self._request("GET", "/v1/order/matchresults", params=params)
            rows = payload.get("data") if isinstance(payload, dict) else None
            page = [row for row in (rows or []) if isinstance(row, dict)]
            events.extend(page)
            if len(page) < PAGE_SIZE:
                break
            next_from = event_get(page[-1], "id")
            if next_from is None or str(next_from) == str(cursor):
                break
            cursor = str(next_from)
        return events

    def fetch_orders(self, start_ms: int, end_ms: int, symbol: Optional[str]) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {
            "start-time": start_ms,
            "end-time": end_ms,
            "direct": "next",
            "size": 1000,
        }
        if symbol:
            params["symbol"] = symbol
        payload = self._request("GET", "/v1/order/history", params=params)
        rows = payload.get("data") if isinstance(payload, dict) else None
        return [row for row in (rows or []) if isinstance(row, dict)]

    def fetch_c2c_orders(self, start_ms: int, end_ms: int) -> List[Dict[str, Any]]:
        events: List[Dict[str, Any]] = []
        from_id: Optional[int] = None
        while True:
            params: Dict[str, Any] = {
                "startTime": start_ms,
                "endTime": end_ms,
                "direct": "next",
                "limit": C2C_PAGE_SIZE,
            }
            if from_id is not None:
                params["fromId"] = from_id
            payload = self._request("GET", "/v1/api/c2c/order/history", params=params)
            data = payload.get("data") if isinstance(payload, dict) else None
            if isinstance(data, list):
                page = [row for row in data if isinstance(row, dict)]
            elif isinstance(data, dict):
                rows = data.get("data") or data.get("list") or []
                page = [row for row in rows if isinstance(row, dict)]
            else:
                page = []
            events.extend(page)
            if len(page) < C2C_PAGE_SIZE:
                break
            next_from = event_get(page[-1], "query_id", "id", "orderId")
            if next_from is None:
                break
            try:
                next_id = int(next_from)
            except (TypeError, ValueError):
                break
            if next_id == from_id:
                break
            from_id = next_id
        return events


class CoralogixShipper:
    def __init__(
        self,
        api_key: str,
        domain: str,
        application_name: str,
        subsystem_name: str,
        batch_size: int = 200,
        timeout: float = 60.0,
        session: Optional[requests.Session] = None,
    ) -> None:
        domain = domain.lstrip(".").strip()
        self.url = f"https://ingress.{domain}/logs/v1/singles"
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        self.application_name = application_name
        self.subsystem_name = subsystem_name
        self.batch_size = max(1, batch_size)
        self.timeout = timeout
        self.session = session or requests.Session()

    def _to_cx_record(self, event: Dict[str, Any], *, category: str) -> Dict[str, Any]:
        ts = event_timestamp_ms(event) or utc_now_ms()
        computer = event_get(event, "chain", "currency", "symbol")
        record: Dict[str, Any] = {
            "applicationName": self.application_name,
            "subsystemName": self.subsystem_name,
            "severity": map_severity(event.get("event_source") or event.get("cx_category"), event),
            "category": category,
            "timestamp": ts,
            "text": json.dumps(event, separators=(",", ":"), default=str),
        }
        if computer:
            record["computerName"] = str(computer)
        return record

    def ship(self, events: Iterable[Dict[str, Any]], *, category: str) -> int:
        batch: List[Dict[str, Any]] = []
        sent = 0

        def flush() -> None:
            nonlocal sent, batch
            if not batch:
                return
            resp = self.session.post(
                self.url,
                headers=self.headers,
                data=json.dumps(batch, separators=(",", ":")),
                timeout=self.timeout,
            )
            if not resp.ok:
                raise RuntimeError(
                    f"Coralogix ingest error {resp.status_code}: {resp.text[:500]}"
                )
            sent += len(batch)
            LOGGER.info("Shipped %s logs to Coralogix (%s)", len(batch), category)
            batch = []

        for event in events:
            enriched = dict(event)
            enriched.setdefault("cx_source", "htx")
            enriched.setdefault("cx_category", category)
            batch.append(self._to_cx_record(enriched, category=category))
            if len(batch) >= self.batch_size:
                flush()
        flush()
        return sent


def window_start_ms(state: StateStore, key: str, lookback_minutes: int) -> int:
    now_ms = utc_now_ms()
    lookback_ms = lookback_minutes * 60 * 1000
    window_start = now_ms - lookback_ms
    overlap_ms = OVERLAP_SECONDS * 1000
    last_time_ms = state.get_last_time_ms(key)
    if last_time_ms is not None and last_time_ms < window_start:
        LOGGER.info("Catching up %s from last checkpoint (gap larger than lookback)", key)
        return max(0, last_time_ms - overlap_ms)
    return max(0, window_start - overlap_ms)


def iter_time_windows(start_ms: int, end_ms: int, max_span_ms: int) -> List[tuple[int, int]]:
    if start_ms >= end_ms or max_span_ms <= 0:
        return []
    windows: List[tuple[int, int]] = []
    cursor = start_ms
    while cursor < end_ms:
        chunk_end = min(cursor + max_span_ms, end_ms)
        windows.append((cursor, chunk_end))
        cursor = chunk_end
    return windows


def filter_new_events(
    source: str,
    events: List[Dict[str, Any]],
    seen_ids: Set[str],
    extra: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    kept: List[Dict[str, Any]] = []
    for event in events:
        if not isinstance(event, dict):
            continue
        enriched = dict(event)
        if extra:
            enriched.update(extra)
        enriched["event_source"] = f"htx_{source}"
        event_id = event_id_for(source, enriched)
        if event_id and event_id in seen_ids:
            continue
        if event_id:
            enriched["cx_event_id"] = event_id
        kept.append(enriched)
    return kept


def ship_source(
    source: str,
    events: List[Dict[str, Any]],
    shipper: CoralogixShipper,
    state: StateStore,
    state_key: str,
    *,
    dry_run: bool,
    window_end_ms: Optional[int] = None,
) -> int:
    new_ids: List[str] = []
    last_ts = state.get_last_time_ms(state_key)
    for event in events:
        event_id = str(event.get("cx_event_id") or event_id_for(source, event) or "")
        if event_id:
            new_ids.append(event_id)
        event_ts = event_timestamp_ms(event)
        if event_ts is not None:
            last_ts = event_ts if last_ts is None else max(last_ts, event_ts)
    if window_end_ms is not None:
        last_ts = window_end_ms if last_ts is None else max(last_ts, window_end_ms)

    if not events:
        LOGGER.info("%s: no new events", state_key)
        if not dry_run and last_ts is not None:
            state.update(state_key, [], last_ts)
            state.save()
        return 0

    if dry_run:
        LOGGER.info("Dry run: would ship %s %s events", len(events), state_key)
        for event in events[:3]:
            LOGGER.info("Sample %s: %s", state_key, json.dumps(event, default=str)[:400])
        return 0

    sent = shipper.ship(events, category=f"htx-{source}")
    state.update(state_key, new_ids, last_ts)
    state.save()
    LOGGER.info("%s: shipped %s events", state_key, sent)
    return sent


def poll_source_windows(
    source: str,
    state_key: str,
    fetch_fn: Callable[[int, int], List[Dict[str, Any]]],
    shipper: CoralogixShipper,
    state: StateStore,
    *,
    lookback_minutes: int,
    now_ms: int,
    dry_run: bool,
    extra: Optional[Dict[str, Any]] = None,
    log_label: Optional[str] = None,
) -> int:
    label = log_label or state_key
    start_ms = window_start_ms(state, state_key, lookback_minutes)
    total = 0
    for chunk_start, chunk_end in iter_time_windows(
        start_ms, now_ms, SOURCE_MAX_WINDOW_MS[source]
    ):
        try:
            raw = fetch_fn(chunk_start, chunk_end)
        except RuntimeError as exc:
            LOGGER.error("%s failed: %s", label, exc)
            break
        events = filter_new_events(source, raw, state.get_seen_ids(state_key), extra=extra)
        LOGGER.info(
            "%s scan: scanned=%s kept=%s window=%s .. %s",
            label,
            len(raw),
            len(events),
            ms_to_iso(chunk_start),
            ms_to_iso(chunk_end),
        )
        total += ship_source(
            source,
            events,
            shipper,
            state,
            state_key,
            dry_run=dry_run,
            window_end_ms=chunk_end,
        )
    return total


def poll_sources(
    htx: HtxClient,
    shipper: CoralogixShipper,
    state: StateStore,
    *,
    sources: List[str],
    lookback_minutes: int,
    account_types: List[str],
    symbols: List[str],
    dry_run: bool,
) -> int:
    now_ms = utc_now_ms()
    total = 0

    if "deposit" in sources:
        total += poll_source_windows(
            "deposit",
            "deposit",
            htx.fetch_deposits,
            shipper,
            state,
            lookback_minutes=lookback_minutes,
            now_ms=now_ms,
            dry_run=dry_run,
            log_label="Deposit",
        )

    if "withdraw" in sources:
        total += poll_source_windows(
            "withdraw",
            "withdraw",
            htx.fetch_withdrawals,
            shipper,
            state,
            lookback_minutes=lookback_minutes,
            now_ms=now_ms,
            dry_run=dry_run,
            log_label="Withdraw",
        )

    if "transfer" in sources:
        try:
            accounts = htx.list_accounts()
        except RuntimeError as exc:
            LOGGER.error("Account list failed: %s", exc)
            accounts = []
        wanted = {item.lower() for item in account_types}
        selected = [
            acc
            for acc in accounts
            if str(acc.get("state") or "").lower() == "working"
            and (not wanted or str(acc.get("type") or "").lower() in wanted)
        ]
        if not selected:
            LOGGER.warning("No working HTX accounts matched HTX_ACCOUNT_TYPES=%s", account_types)
        for account in selected:
            account_id = str(account.get("id"))
            account_type = str(account.get("type") or "")
            total += poll_source_windows(
                "transfer",
                f"transfer:{account_type}:{account_id}",
                lambda start, end, account_id=account_id: htx.fetch_transfers(account_id, start, end),
                shipper,
                state,
                lookback_minutes=lookback_minutes,
                now_ms=now_ms,
                dry_run=dry_run,
                extra={"accountType": account_type, "accountId": account_id},
                log_label=f"Transfer {account_type}:{account_id}",
            )

    if "c2c" in sources:
        try:
            total += poll_source_windows(
                "c2c",
                "c2c",
                htx.fetch_c2c_orders,
                shipper,
                state,
                lookback_minutes=lookback_minutes,
                now_ms=now_ms,
                dry_run=dry_run,
                log_label="C2C",
            )
        except Exception as exc:
            LOGGER.error("C2C failed: %s", exc)

    if "trade" in sources:
        for symbol in symbols:
            total += poll_source_windows(
                "trade",
                f"trade:{symbol}",
                lambda start, end, symbol=symbol: htx.fetch_trades(symbol, start, end),
                shipper,
                state,
                lookback_minutes=lookback_minutes,
                now_ms=now_ms,
                dry_run=dry_run,
                log_label=f"Trade {symbol}",
            )

    if "order" in sources:
        symbol_targets = symbols or [None]
        for symbol in symbol_targets:
            total += poll_source_windows(
                "order",
                f"order:{symbol or '*'}",
                lambda start, end, symbol=symbol: htx.fetch_orders(start, end, symbol),
                shipper,
                state,
                lookback_minutes=lookback_minutes,
                now_ms=now_ms,
                dry_run=dry_run,
                log_label=f"Order {symbol or '*'}",
            )

    return total


def resolve_lookback_minutes(args: argparse.Namespace) -> int:
    if getattr(args, "lookback_minutes", None) is not None:
        return int(args.lookback_minutes)
    if getattr(args, "lookback_hours", None) is not None:
        return int(args.lookback_hours) * 60
    if os.getenv("LOOKBACK_MINUTES"):
        return int(os.getenv("LOOKBACK_MINUTES", "5"))
    if os.getenv("LOOKBACK_HOURS"):
        return int(os.getenv("LOOKBACK_HOURS", "1")) * 60
    return 5


def run_once(args: argparse.Namespace) -> int:
    sources = [s.lower() for s in env_csv("HTX_SOURCES", DEFAULT_SOURCES)]
    unknown = [s for s in sources if s not in KNOWN_SOURCES]
    if unknown:
        raise SystemExit(f"Unknown HTX_SOURCES: {unknown}. Known: {sorted(KNOWN_SOURCES)}")

    symbols = [s.lower() for s in env_csv("HTX_SYMBOLS")]
    if "trade" in sources and not symbols:
        raise SystemExit(
            "HTX_SYMBOLS is required when HTX_SOURCES includes trade "
            "(comma-separated, e.g. btcusdt,ethusdt)."
        )

    htx = HtxClient(
        api_key=require_env("HTX_API_KEY"),
        api_secret=require_env("HTX_API_SECRET"),
        base_url=os.getenv("HTX_BASE_URL", "https://api.huobi.pro").strip(),
        timeout=float(os.getenv("HTTP_TIMEOUT_SECONDS", "60")),
    )
    htx.sync_time()

    shipper = CoralogixShipper(
        api_key=(
            os.getenv("CORALOGIX_SEND_YOUR_DATA_KEY", "").strip()
            if args.dry_run
            else require_env("CORALOGIX_SEND_YOUR_DATA_KEY")
        )
        or "dry-run",
        domain=os.getenv("CORALOGIX_DOMAIN", "coralogix.com").strip(),
        application_name=os.getenv("CORALOGIX_APPLICATION_NAME", "htx"),
        subsystem_name=os.getenv("CORALOGIX_SUBSYSTEM_NAME", "exchange-logs"),
        batch_size=int(os.getenv("CORALOGIX_BATCH_SIZE", "200")),
        timeout=float(os.getenv("HTTP_TIMEOUT_SECONDS", "60")),
    )
    state = StateStore(Path(os.getenv("STATE_FILE", "./state.json")))
    lookback_minutes = resolve_lookback_minutes(args)
    LOGGER.info(
        "Polling HTX lookback=%s minute(s) sources=%s dry_run=%s",
        lookback_minutes,
        ",".join(sources),
        args.dry_run,
    )
    return poll_sources(
        htx,
        shipper,
        state,
        sources=sources,
        lookback_minutes=lookback_minutes,
        account_types=[t.lower() for t in env_csv("HTX_ACCOUNT_TYPES", DEFAULT_ACCOUNT_TYPES)],
        symbols=symbols,
        dry_run=args.dry_run,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Poll HTX account activity and ship it to Coralogix"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single poll cycle and exit (recommended for cron)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch HTX logs but do not send to Coralogix or update state",
    )
    parser.add_argument(
        "--lookback-minutes",
        type=int,
        default=None,
        help="Lookback window in minutes (default: 5)",
    )
    parser.add_argument(
        "--lookback-hours",
        type=int,
        default=None,
        help="Lookback window in hours (alternative to --lookback-minutes)",
    )
    parser.add_argument(
        "--log-level",
        default=os.getenv("LOG_LEVEL", "INFO"),
        help="Logging level (default: INFO)",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    load_dotenv()
    parser = build_parser()
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    if args.once or args.dry_run:
        sent = run_once(args)
        LOGGER.info("Done. Total events shipped: %s", sent)
        return 0

    interval = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))
    LOGGER.info("Starting continuous poller (interval=%ss)", interval)
    while True:
        cycle_start = time.time()
        try:
            sent = run_once(args)
            LOGGER.info("Cycle complete. Shipped %s events", sent)
        except Exception:
            LOGGER.exception("Poll cycle failed")
        elapsed = time.time() - cycle_start
        sleep_for = max(1.0, interval - elapsed)
        time.sleep(sleep_for)


if __name__ == "__main__":
    sys.exit(main())
