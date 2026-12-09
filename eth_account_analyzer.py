#!/usr/bin/env python3
"""Robust Etherscan wallet analyzer.

Highlights:
- Etherscan API V2 with configurable chain ID and base URL
- thread-safe global request pacing
- bounded exponential backoff with Retry-After support
- durable atomic TTL cache with schema envelopes and fsync
- parallel balance, price, and transaction requests
- correct fixed-size pagination (no skipped rows)
- precise Decimal-based value and fee calculations
- partial-result reporting with preserved error details
- snapshot-stabilized, duplicate-safe pagination for moving page boundaries
- fail-soft numeric parsing for malformed transaction rows
- machine-readable JSON with partial/error metadata and request metrics
- interruptible retry sleeps and deterministic HTTP session cleanup
- transport-failure session recycling to avoid poisoned pooled connections
- shared rate-limit cooldown and retained partial pages on API failure
- API-key-safe diagnostics and exact bounded EVM integer arithmetic
- explicit unknown transaction status and nonzero exit on incomplete core data

Exit codes: 0 = complete core data (price is optional), 2 = invalid input or
incomplete core data, 130 = interrupted. Sample totals are not full wallet P&L.

Requires:
    pip install requests tabulate
"""

from __future__ import annotations

import argparse
import email.utils
import hashlib
import json
import logging
import math
import os
import random
import re
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Optional, TypeVar
from urllib.parse import quote, quote_plus, urlsplit

import requests
from requests.adapters import HTTPAdapter
from tabulate import tabulate


APP_NAME = "etherscan-wallet-analyzer"
APP_VERSION = "6.3"
DEFAULT_BASE_URL = "https://api.etherscan.io/v2/api"
CACHE_SCHEMA_VERSION = 9
LOG = logging.getLogger("etherscan_wallet")
T = TypeVar("T")
ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
HASH_RE = re.compile(r"^0x[0-9a-fA-F]{64}$")
ZERO = Decimal("0")
WEI = Decimal(10) ** 18
MAX_RETRY_DELAY = 60.0
MAX_UINT256 = 2**256 - 1
DECIMAL_PRECISION = 180


class EtherscanError(RuntimeError):
    """Etherscan returned an error or an unusable response."""


class ValidationError(ValueError):
    """User input or configuration validation failed."""


class RetryableError(RuntimeError):
    def __init__(self, message: str, retry_after: Optional[float] = None, *, throttled: bool = False) -> None:
        super().__init__(message)
        self.retry_after = retry_after
        self.throttled = throttled


@dataclass(frozen=True)
class Settings:
    base_url: str
    chain_id: int
    timeout: float
    connect_timeout: float
    retries: int
    rate_limit: float
    cache_dir: Path
    cache_ttl: int
    max_pages: int
    page_size: int
    no_cache: bool


@dataclass(frozen=True)
class TxView:
    hash: str
    timestamp: str
    direction: str
    counterparty: str
    value_native: Decimal
    fee_native: Decimal
    status: str
    block_number: int
    nonce: int
    method_id: str

    def to_json(self) -> dict[str, Any]:
        result = asdict(self)
        result["value_native"] = decimal_text(self.value_native)
        result["fee_native"] = decimal_text(self.fee_native)
        return result


@dataclass(frozen=True)
class TaskResult:
    value: Any = None
    error: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.error is None


class RateLimiter:
    """Pace actual admissions and share server cooldowns across workers."""

    def __init__(self, calls_per_second: float) -> None:
        if not math.isfinite(calls_per_second) or calls_per_second <= 0:
            raise ValidationError("rate limit must be finite and greater than zero")
        self._interval = 1.0 / calls_per_second
        if not math.isfinite(self._interval):
            raise ValidationError("rate limit is too small")
        self._next_allowed = 0.0
        self._lock = threading.Lock()

    def defer(self, delay: float) -> None:
        """Prevent other workers from immediately retrying a throttled API."""
        with self._lock:
            self._next_allowed = max(self._next_allowed, time.monotonic() + delay)

    def wait(self, stop_event: Optional[threading.Event] = None) -> None:
        while True:
            if stop_event is not None and stop_event.is_set():
                raise KeyboardInterrupt
            with self._lock:
                now = time.monotonic()
                remaining = self._next_allowed - now
                if remaining <= 0:
                    self._next_allowed = now + self._interval
                    return
            delay = min(remaining, MAX_RETRY_DELAY)
            if stop_event is None:
                time.sleep(delay)
            elif stop_event.wait(delay):
                raise KeyboardInterrupt


class AtomicJsonCache:
    """Small durable JSON cache. Invalid entries are ignored and replaced on write."""

    def __init__(self, directory: Path, ttl: int, disabled: bool = False) -> None:
        self.directory = directory
        self.ttl = ttl
        self.disabled = disabled

    def _path(self, key: Mapping[str, Any]) -> Path:
        payload = json.dumps(key, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        return self.directory / f"{digest}.json"

    def get(self, key: Mapping[str, Any]) -> Optional[Any]:
        if self.disabled or self.ttl <= 0:
            return None
        path = self._path(key)
        try:
            envelope = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(envelope, dict):
                raise ValueError("cache envelope is not an object")
            if envelope.get("schema") != CACHE_SCHEMA_VERSION:
                return None
            created_at = float(envelope.get("created_at", -1))
            if created_at < 0 or not math.isfinite(created_at):
                raise ValueError("invalid cache timestamp")
            age = time.time() - created_at
            # Reject future-dated entries: a clock correction must not make them immortal.
            if age < -60.0 or age > self.ttl:
                return None
            return envelope.get("value")
        except FileNotFoundError:
            return None
        except (OSError, ValueError, TypeError, OverflowError, RecursionError) as exc:
            LOG.debug("Ignoring unreadable cache file %s: %s", path, exc)
            # Do not unlink: another process may have replaced the file since reading it.
            return None

    def put(self, key: Mapping[str, Any], value: Any) -> None:
        if self.disabled or self.ttl <= 0:
            return
        path = self._path(key)
        tmp: Optional[Path] = None
        envelope = {
            "schema": CACHE_SCHEMA_VERSION,
            "created_at": time.time(),
            "value": value,
        }
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
            data = json.dumps(envelope, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
            with tempfile.NamedTemporaryFile(mode="wb", dir=self.directory, prefix=f".{path.name}.",
                                             suffix=".tmp", delete=False) as fh:
                tmp = Path(fh.name)
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
            fsync_directory(self.directory)
        except (OSError, TypeError, ValueError, RecursionError) as exc:
            LOG.debug("Cache write failed for %s: %s", path, exc)
        finally:
            if tmp is not None:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass


class EtherscanClient:
    def __init__(self, api_key: str, settings: Settings, stop_event: Optional[threading.Event] = None) -> None:
        self.api_key = api_key
        self.settings = settings
        self.stop_event = stop_event or threading.Event()
        self.limiter = RateLimiter(settings.rate_limit)
        self.cache = AtomicJsonCache(settings.cache_dir, settings.cache_ttl, settings.no_cache)
        self._local = threading.local()
        self._sessions: set[requests.Session] = set()
        self._sessions_lock = threading.Lock()
        self._metrics_lock = threading.Lock()
        self._requests = 0
        self._retries = 0
        self._cache_hits = 0
        self._cache_misses = 0
        self.transactions_truncated = False
        self.transactions_error: Optional[str] = None

    def _session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is not None:
            return session

        session = requests.Session()
        adapter = HTTPAdapter(max_retries=0, pool_connections=4, pool_maxsize=4, pool_block=True)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update({"Accept": "application/json", "User-Agent": f"{APP_NAME}/{APP_VERSION}"})
        self._local.session = session
        with self._sessions_lock:
            self._sessions.add(session)
        return session

    def close(self) -> None:
        with self._sessions_lock:
            sessions = list(self._sessions)
            self._sessions.clear()
        self._local.session = None
        for session in sessions:
            try:
                session.close()
            except Exception:
                LOG.debug("Session close failed", exc_info=True)

    def metrics(self) -> dict[str, int]:
        with self._metrics_lock:
            return {
                "http_attempts": self._requests,
                "retries": self._retries,
                "cache_hits": self._cache_hits,
                "cache_misses": self._cache_misses,
            }

    def _note_cache(self, hit: bool) -> None:
        with self._metrics_lock:
            if hit:
                self._cache_hits += 1
            else:
                self._cache_misses += 1

    def _note_attempt(self, retry: bool) -> None:
        with self._metrics_lock:
            self._requests += 1
            if retry:
                self._retries += 1

    def request(self, *, module: str, action: str, **params: Any) -> Any:
        query = {
            "chainid": str(self.settings.chain_id),
            "module": module,
            "action": action,
            **params,
            "apikey": self.api_key,
        }
        last_error: Optional[str] = None

        for attempt in range(self.settings.retries + 1):
            if self.stop_event.is_set():
                raise KeyboardInterrupt
            self.limiter.wait(self.stop_event)
            self._note_attempt(retry=attempt > 0)
            response: Optional[requests.Response] = None
            try:
                response = self._session().get(
                    self.settings.base_url,
                    params=query,
                    timeout=(self.settings.connect_timeout, self.settings.timeout),
                    allow_redirects=False,
                )

                if response.status_code in (408, 425, 429) or 500 <= response.status_code <= 599:
                    raise RetryableError(
                        f"HTTP {response.status_code}",
                        retry_after=parse_retry_after(response.headers.get("Retry-After")),
                        throttled=response.status_code == 429,
                    )

                if 300 <= response.status_code < 400:
                    raise EtherscanError(f"HTTP redirect for {module}/{action}; configure the final API URL")
                response.raise_for_status()
                payload = decode_json_response(response, redact=self._redact)
                status = str(payload.get("status", ""))
                message = str(payload.get("message", ""))
                result = payload.get("result")
                # Scan error strings only, never successful transaction payloads.
                combined = f"{message} {result if isinstance(result, str) else ''}".lower()
                if status != "1":
                    if is_retryable_api_error(combined):
                        raise RetryableError(
                            str(result or message or "temporary API error"),
                            retry_after=parse_retry_after(response.headers.get("Retry-After")),
                            throttled="rate limit" in combined or "too many requests" in combined,
                        )
                    if (status == "0" and module == "account" and action == "txlist"
                            and is_no_records(message, result)):
                        return []
                    detail = result if result not in (None, "") else message
                    if status != "0":
                        raise EtherscanError(f"Etherscan {module}/{action}: invalid or missing status {status!r}: {detail}")
                    raise EtherscanError(f"Etherscan {module}/{action}: {detail}")
                if "result" not in payload:
                    raise EtherscanError(f"Etherscan {module}/{action}: missing result")
                return result

            except RetryableError as exc:
                last_error = self._redact(exc)
                delay = exc.retry_after if exc.retry_after is not None else backoff(attempt)
                if exc.throttled or exc.retry_after is not None:
                    self.limiter.defer(delay)
            except (requests.Timeout, requests.ConnectionError, requests.exceptions.ChunkedEncodingError,
                    requests.exceptions.ContentDecodingError) as exc:
                last_error = self._redact(exc)
                delay = backoff(attempt)
                # A connection that just failed is cheap to replace and may contain bad pooled state.
                self._discard_thread_session()
            except requests.HTTPError as exc:
                status = exc.response.status_code if exc.response is not None else "unknown"
                preview = response_preview(exc.response, redact=self._redact)
                raise EtherscanError(self._redact(f"HTTP {status} for {module}/{action}: {preview}")) from None
            except (EtherscanError, requests.RequestException) as exc:
                raise EtherscanError(self._redact(exc)) from None
            finally:
                if response is not None:
                    response.close()

            if attempt >= self.settings.retries:
                break
            LOG.warning(
                "%s/%s failed (%s); retrying in %.2fs [%d/%d]",
                module, action, last_error, delay, attempt + 1, self.settings.retries,
            )
            interruptible_sleep(delay, self.stop_event)

        raise EtherscanError(
            f"Etherscan {module}/{action} failed after {self.settings.retries + 1} attempts: {last_error}"
        )

    def _redact(self, value: Any) -> str:
        text = str(value)
        if self.api_key:
            for secret in sorted({self.api_key, quote(self.api_key, safe=""), quote_plus(self.api_key)},
                                 key=len, reverse=True):
                text = text.replace(secret, "[REDACTED]")
        return text

    def _discard_thread_session(self) -> None:
        session = getattr(self._local, "session", None)
        if session is None:
            return
        self._local.session = None
        with self._sessions_lock:
            self._sessions.discard(session)
        try:
            session.close()
        except Exception:
            pass

    def balance(self, address: str) -> Decimal:
        # A malformed balance response must never silently become a zero balance.
        result = self.request(module="account", action="balance", address=address, tag="latest")
        amount = parse_uint256(result)
        if amount is None:
            raise EtherscanError("Invalid balance: expected a non-negative integer in wei")
        return wei_to_native(amount)

    def eth_price(self) -> Optional[Decimal]:
        result = self.request(module="stats", action="ethprice")
        if not isinstance(result, dict):
            raise EtherscanError("ethprice returned a non-object result")
        price = parse_decimal(result.get("ethusd"), field="ethusd", required=False)
        if price is None or price <= 0 or not -100 <= price.adjusted() <= 100:
            raise EtherscanError("Invalid ETH/USD price")
        return price

    def transactions(self, address: str, count: int) -> list[dict[str, Any]]:
        self.transactions_truncated = False
        self.transactions_error = None
        if count < 0:
            raise ValidationError("transaction count must be zero or greater")
        if count == 0:
            return []

        cache_key = {
            "schema": CACHE_SCHEMA_VERSION,
            "chain_id": self.settings.chain_id,
            "base_url": self.settings.base_url,
            "address": address.lower(),
            "count": count,
            "max_pages": self.settings.max_pages,
            "page_size": self.settings.page_size,
        }
        cached = self.cache.get(cache_key)
        if valid_cached_transactions(cached, address, count):
            self._note_cache(True)
            LOG.debug("Transaction cache hit (%d rows)", len(cached))
            return cached
        self._note_cache(False)

        collected: list[dict[str, Any]] = []
        seen: set[str] = set()
        previous_block: Optional[int] = None
        # Keep offset fixed across pages. Changing it between pages would skip rows.
        offset = min(self.settings.page_size, max(1, count), 10000)
        # Etherscan's documented high endblock sentinel also accommodates fast chains.
        snapshot_endblock = 9999999999

        for page in range(1, self.settings.max_pages + 1):
            try:
                result = self.request(
                    module="account", action="txlist", address=address,
                    startblock=0, endblock=snapshot_endblock, page=page,
                    offset=offset, sort="desc",
                )
                if not isinstance(result, list):
                    raise EtherscanError("txlist returned a non-list result")
                if result and not any(isinstance(row, dict) and row for row in result):
                    raise EtherscanError(f"txlist page {page} contained no usable rows")
            except EtherscanError as exc:
                self.transactions_truncated = True
                if not collected:
                    raise
                self.transactions_error = f"Page {page}: {self._redact(exc)}"
                break
            if not result:
                break

            page_blocks: list[int] = []
            new_rows = 0
            for row in result:
                if not isinstance(row, dict) or not row:
                    self.transactions_truncated = True
                    LOG.debug("Skipping unusable txlist row on page %d", page)
                    continue
                block = parse_uint256(row.get("blockNumber"))
                if block is not None and block <= snapshot_endblock:
                    page_blocks.append(block)
                    if previous_block is not None and block > previous_block:
                        self.transactions_truncated = True
                    previous_block = block
                elif block is not None and block > snapshot_endblock:
                    self.transactions_truncated = True
                    continue
                else:
                    self.transactions_truncated = True
                tx_hash = str(row.get("hash") or "").lower()
                if not transaction_row_valid(row, address):
                    self.transactions_truncated = True
                dedupe_key = tx_hash or json.dumps(row, sort_keys=True, default=str)
                if dedupe_key in seen:
                    self.transactions_truncated = True
                    continue
                seen.add(dedupe_key)
                collected.append(row)
                new_rows += 1
                if len(collected) >= count:
                    break

            # Freeze subsequent page boundaries to the newest block observed on page 1.
            if page == 1 and page_blocks:
                snapshot_endblock = max(page_blocks)

            if len(collected) >= count:
                break
            if new_rows == 0:
                self.transactions_truncated = True
                LOG.warning("No new transactions on page %d; stopping pagination", page)
                break
            if len(result) < offset:
                break
        else:
            if len(collected) < count:
                self.transactions_truncated = True
                LOG.warning(
                    "Reached --max-pages=%d before collecting %d transactions (got %d)",
                    self.settings.max_pages, count, len(collected),
                )

        collected = collected[:count]
        # Incomplete or inconsistent samples must not become complete cache hits.
        if not self.transactions_truncated:
            self.cache.put(cache_key, collected)
        return collected


def decode_json_response(
    response: requests.Response, *, redact: Callable[[Any], str] = str,
) -> dict[str, Any]:
    try:
        payload = response.json()
    except (ValueError, RecursionError):
        raise RetryableError(f"Invalid JSON response: {response_preview(response, redact=redact)!r}") from None
    if not isinstance(payload, dict):
        raise EtherscanError(f"Unexpected API response type: {type(payload).__name__}")
    return payload


def response_preview(
    response: Optional[requests.Response], limit: int = 240, *,
    redact: Callable[[Any], str] = str,
) -> str:
    if response is None:
        return "no response body"
    # Redact before slicing: a key crossing the preview boundary must not leak.
    return redact(response.text)[:limit].replace("\r", " ").replace("\n", " ").strip() or "empty body"


def fsync_directory(directory: Path) -> None:
    """Best-effort directory fsync so os.replace() is durable on POSIX."""
    if os.name != "posix":
        return
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def interruptible_sleep(delay: float, stop_event: threading.Event) -> None:
    if delay <= 0:
        return
    if stop_event.wait(min(delay, MAX_RETRY_DELAY)):
        raise KeyboardInterrupt


def backoff(attempt: int) -> float:
    # Saturate before exponentiation to avoid enormous integers for high retry counts.
    return min(20.0, 0.8 * (2 ** min(attempt, 5))) + random.uniform(0.0, 0.35)


def parse_retry_after(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        seconds = float(value)
        if math.isfinite(seconds):
            return min(max(seconds, 0.0), MAX_RETRY_DELAY)
    except (TypeError, ValueError, OverflowError):
        pass

    try:
        retry_at = email.utils.parsedate_to_datetime(value)
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        seconds = (retry_at - datetime.now(timezone.utc)).total_seconds()
        if not math.isfinite(seconds):
            return None
        return min(max(seconds, 0.0), MAX_RETRY_DELAY)
    except (TypeError, ValueError, OverflowError):
        return None


def is_retryable_api_error(text: str) -> bool:
    markers = (
        "rate limit",
        "too many requests",
        "temporarily unavailable",
        "timeout",
        "server too busy",
        "please try again",
        "query timeout",
    )
    return any(marker in text for marker in markers)


def is_no_records(message: str, result: Any) -> bool:
    text = f"{message} {result if isinstance(result, str) else ''}".lower()
    return (result is None or isinstance(result, str) or result == []) and (
        "no transactions found" in text or "no records found" in text
    )


def validate_address(value: str) -> str:
    normalized = value.strip()
    if not ADDRESS_RE.fullmatch(normalized):
        raise ValidationError("address must be 0x followed by exactly 40 hexadecimal characters")
    return normalized.lower()


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValidationError(f"{name} must be an integer, got {raw!r}") from exc


def positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if number <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return number


def non_negative_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc
    if number < 0:
        raise argparse.ArgumentTypeError("must be zero or greater")
    return number


def positive_float(value: str) -> float:
    try:
        number = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a number") from exc
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("must be a finite number greater than zero")
    return number


def validate_base_url(value: str) -> str:
    url = value.strip()
    try:
        parsed = urlsplit(url)
        hostname = parsed.hostname
        _ = parsed.port  # Validate malformed or out-of-range ports.
    except ValueError as exc:
        raise ValidationError(f"invalid base URL: {exc}") from exc
    if parsed.scheme not in {"http", "https"} or not hostname:
        raise ValidationError("base URL must be an absolute http:// or https:// URL")
    if parsed.username is not None or parsed.password is not None:
        raise ValidationError("base URL must not contain embedded credentials")
    if parsed.fragment:
        raise ValidationError("base URL must not contain a fragment")
    return url


def parse_decimal(value: Any, *, field: str, required: bool = True) -> Optional[Decimal]:
    if value is None or value == "":
        if required:
            raise EtherscanError(f"Missing numeric field: {field}")
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        if required:
            raise EtherscanError(f"Invalid numeric field {field}: {value!r}") from exc
        return None
    if not number.is_finite():
        if required:
            raise EtherscanError(f"Non-finite numeric field {field}: {value!r}")
        return None
    return number


def safe_decimal(value: Any, default: Decimal = ZERO) -> Decimal:
    try:
        parsed = parse_decimal(value, field="numeric value", required=False)
        return parsed if parsed is not None else default
    except EtherscanError:
        return default


def safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return default


def parse_uint256(value: Any) -> Optional[int]:
    """Accept only non-negative, base-10 EVM integers within uint256 range."""
    if type(value) is int:
        return value if 0 <= value <= MAX_UINT256 else None
    if not isinstance(value, str) or not value or not value.isascii() or not value.isdecimal():
        return None
    digits = value.lstrip("0") or "0"
    if len(digits) > 78:
        return None
    number = int(digits)
    return number if number <= MAX_UINT256 else None


def wei_to_native(value: Any) -> Decimal:
    amount = parse_uint256(value)
    if amount is None:
        return ZERO
    with localcontext() as ctx:
        ctx.prec = DECIMAL_PRECISION
        return Decimal(amount) / WEI


def decimal_text(value: Decimal) -> str:
    if not value:
        return "0"
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def utc_timestamp(value: Any) -> str:
    timestamp = parse_uint256(value)
    if timestamp is None:
        return "N/A"
    try:
        return datetime.fromtimestamp(timestamp, tz=timezone.utc).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError, OverflowError):
        return "N/A"


def short_address(value: str) -> str:
    if len(value) <= 18:
        return value
    return f"{value[:10]}…{value[-6:]}"


def transaction_status(tx: Mapping[str, Any]) -> str:
    is_error = str(tx.get("isError") if tx.get("isError") is not None else "")
    receipt_status = str(tx.get("txreceipt_status") if tx.get("txreceipt_status") is not None else "")
    # Pre-Byzantium transactions may have no receipt status; isError remains usable.
    if is_error == "1" or receipt_status == "0":
        return "failed"
    if is_error not in {"", "0"} or receipt_status not in {"", "1"}:
        return "unknown"
    return "ok" if is_error == "0" or receipt_status == "1" else "unknown"


def paid_gas_price(tx: Mapping[str, Any]) -> Optional[int]:
    # Prefer a valid effective price, including zero, over the fallback price.
    gas_price = parse_uint256(tx.get("effectiveGasPrice"))
    return gas_price if gas_price is not None else parse_uint256(tx.get("gasPrice"))


def transaction_numeric_fields_valid(tx: Mapping[str, Any], address: str) -> bool:
    if parse_uint256(tx.get("value")) is None:
        return False
    if str(tx.get("from") or "").lower() == address.lower():
        return parse_uint256(tx.get("gasUsed")) is not None and paid_gas_price(tx) is not None
    return True


def transaction_recipient(tx: Mapping[str, Any]) -> str:
    # Contract creation transactions have an empty `to` and a separate address.
    return str(tx.get("to") or tx.get("contractAddress") or "").lower()


def transaction_row_valid(tx: Mapping[str, Any], address: str) -> bool:
    sender = str(tx.get("from") or "").lower()
    recipient = transaction_recipient(tx)
    return (
        HASH_RE.fullmatch(str(tx.get("hash") or "")) is not None
        and ADDRESS_RE.fullmatch(sender) is not None
        and (not recipient or ADDRESS_RE.fullmatch(recipient) is not None)
        and address.lower() in (sender, recipient)
        and parse_uint256(tx.get("blockNumber")) is not None
        and parse_uint256(tx.get("nonce")) is not None
        and utc_timestamp(tx.get("timeStamp")) != "N/A"
        and transaction_status(tx) != "unknown"
        and transaction_numeric_fields_valid(tx, address)
    )


def valid_cached_transactions(rows: Any, address: str, count: int) -> bool:
    if not isinstance(rows, list) or len(rows) > count:
        return False
    seen: set[str] = set()
    previous_block = 9999999999
    for row in rows:
        if not isinstance(row, dict) or not transaction_row_valid(row, address):
            return False
        block = parse_uint256(row["blockNumber"])
        tx_hash = str(row["hash"]).lower()
        if block is None or block > previous_block or tx_hash in seen:
            return False
        previous_block = block
        seen.add(tx_hash)
    return True


def transaction_fee_native(tx: Mapping[str, Any]) -> Decimal:
    gas_used = parse_uint256(tx.get("gasUsed"))
    gas_price = paid_gas_price(tx)
    if gas_used is None or gas_price is None:
        return ZERO
    with localcontext() as ctx:
        ctx.prec = DECIMAL_PRECISION
        return Decimal(gas_used * gas_price) / WEI


def normalize_transactions(rows: Iterable[Mapping[str, Any]], address: str) -> list[TxView]:
    views: list[TxView] = []
    address = address.lower()
    for tx in rows:
        sender = str(tx.get("from") or "").lower()
        recipient = transaction_recipient(tx)

        if sender == address and recipient == address:
            direction = "self"
            counterparty = address
        elif sender == address:
            direction = "out"
            counterparty = recipient or str(tx.get("contractAddress") or "contract creation").lower()
        elif recipient == address:
            direction = "in"
            counterparty = sender or "unknown"
        else:
            direction = "other"
            counterparty = recipient or sender or "unknown"

        method_id = str(tx.get("methodId") or "")
        if not method_id:
            input_data = str(tx.get("input") or "")
            method_id = input_data[:10] if input_data.startswith("0x") and len(input_data) >= 10 else ""

        views.append(
            TxView(
                hash=str(tx.get("hash") or ""),
                timestamp=utc_timestamp(tx.get("timeStamp")),
                direction=direction,
                counterparty=counterparty,
                value_native=wei_to_native(tx.get("value")),
                fee_native=transaction_fee_native(tx) if sender == address else ZERO,
                status=transaction_status(tx),
                block_number=parse_uint256(tx.get("blockNumber")) or 0,
                nonce=parse_uint256(tx.get("nonce")) or 0,
                method_id=method_id,
            )
        )
    return views


def summarize(views: Iterable[TxView]) -> dict[str, Decimal | int]:
    with localcontext() as ctx:
        ctx.prec = DECIMAL_PRECISION
        received = ZERO
        sent = ZERO
        fees = ZERO
        failed = 0
        successful = 0
        unknown = 0

        for tx in views:
            fees += tx.fee_native
            if tx.status == "failed":
                failed += 1
                continue
            if tx.status != "ok":
                unknown += 1
                continue
            successful += 1
            if tx.direction == "in":
                received += tx.value_native
            elif tx.direction == "out":
                sent += tx.value_native

        return {
            "received": received,
            "sent": sent,
            "fees": fees,
            "failed": failed,
            "successful": successful,
            "unknown": unknown,
            "net": received - sent - fees,
        }


def run_parallel(
    tasks: Mapping[str, Callable[[], T]],
    workers: int = 3,
    stop_event: Optional[threading.Event] = None,
) -> dict[str, TaskResult]:
    if not tasks:
        return {}
    stop_event = stop_event or threading.Event()
    results: dict[str, TaskResult] = {}
    pool = ThreadPoolExecutor(
        max_workers=min(max(1, workers), len(tasks)), thread_name_prefix="etherscan-api"
    )
    futures = {}
    try:
        for name, func in tasks.items():
            futures[pool.submit(func)] = name
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = TaskResult(value=future.result())
            except KeyboardInterrupt:
                stop_event.set()
                raise
            except Exception as exc:
                LOG.error("%s request failed: %s", name, exc)
                results[name] = TaskResult(error=f"{type(exc).__name__}: {exc}")
    except BaseException:
        stop_event.set()
        for future in futures:
            future.cancel()
        raise
    finally:
        # Wait for in-flight tasks before their HTTP sessions are closed.
        pool.shutdown(wait=True, cancel_futures=True)
    return results


def render_text(
    *,
    address: str,
    chain_id: int,
    native_symbol: str,
    balance: Optional[Decimal],
    eth_price: Optional[Decimal],
    views: list[TxView],
    summary: Mapping[str, Decimal | int],
    errors: Mapping[str, str],
    metrics: Mapping[str, int],
    truncated: bool = False,
    requested_count: Optional[int] = None,
) -> None:
    unit = native_symbol.upper()
    print(f"\n{APP_NAME.upper()} REPORT")
    print("=" * 76)
    print(f"Address:             {address}")
    print(f"Chain ID:            {chain_id}")
    print(f"Native balance:      {format_native(balance, unit)}")
    print(f"ETH/USD:             {format_usd(eth_price)}")
    print(f"Sample received:     {format_native(summary['received'], unit)}")
    print(f"Sample sent:         {format_native(summary['sent'], unit)}")
    print(f"Sample fees:         {format_native(summary['fees'], unit)}")
    print(f"Sample net movement: {format_native(summary['net'], unit)}")
    print(
        f"Transactions:        {len(views)} "
        f"({summary['successful']} successful, {summary['failed']} failed"
        + (f", {summary['unknown']} unknown" if summary.get("unknown") else "") + ")"
    )
    print("\nNote: sample totals cover only displayed normal transactions; fees exclude chain-specific extras.")
    if summary.get("unknown"):
        print("Values of transactions with unknown status are excluded from movement totals.")
    if truncated:
        print("WARNING: transaction sample may be incomplete (page limit, API failure or inconsistent rows).", file=sys.stderr)
    if errors:
        print("WARNING: partial result; one or more API tasks failed:", file=sys.stderr)
        for name, error in sorted(errors.items()):
            print(f"  - {name}: {error}", file=sys.stderr)
    print(
        f"HTTP attempts: {metrics.get('http_attempts', 0)}; "
        f"retries: {metrics.get('retries', 0)}; "
        f"tx-cache hits/misses: {metrics.get('cache_hits', 0)}/{metrics.get('cache_misses', 0)}\n"
    )

    rows = [
        [
            tx.timestamp.replace("T", " ").replace("Z", ""),
            tx.direction,
            tx.status,
            format(tx.value_native, ".8f"),
            format(tx.fee_native, ".8f") if tx.fee_native else "-",
            short_address(tx.counterparty),
            tx.method_id or "-",
            tx.hash[:14] + ("…" if len(tx.hash) > 14 else ""),
        ]
        for tx in views
    ]
    if rows:
        print(
            tabulate(
                rows,
                headers=[
                    "UTC time",
                    "Dir",
                    "Status",
                    f"Value {unit}",
                    f"Fee {unit}",
                    "Counterparty",
                    "Method",
                    "Hash",
                ],
                tablefmt="simple_grid",
                disable_numparse=True,
            )
        )
    elif "transactions" in errors:
        print("Normal transaction data unavailable.")
    elif truncated:
        print("No usable normal transactions in the incomplete sample.")
    elif requested_count == 0:
        print("Normal transaction history not requested.")
    else:
        print("No normal transactions found.")


def format_native(value: Any, symbol: str) -> str:
    if not isinstance(value, Decimal):
        return "N/A"
    return f"{value:.8f} {symbol}"


def format_usd(value: Optional[Decimal]) -> str:
    return "N/A" if value is None else f"${value:,.2f}"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Analyze an EVM address through Etherscan API V2.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("address", help="EVM address (0x + 40 hex characters)")
    parser.add_argument("--apikey", default=argparse.SUPPRESS, help="Etherscan API key (or ETHERSCAN_API_KEY)")
    parser.add_argument(
        "--base-url",
        default=os.getenv("ETHERSCAN_BASE_URL", DEFAULT_BASE_URL),
        help="Etherscan-compatible API V2 URL",
    )
    parser.add_argument(
        "--chain-id",
        type=positive_int,
        default=os.getenv("ETHERSCAN_CHAIN_ID", "").strip() or "1",
        help="EVM chain ID",
    )
    parser.add_argument("--native-symbol", default=os.getenv("NATIVE_SYMBOL", "ETH"))
    parser.add_argument("--count", type=non_negative_int, default=10, help="recent normal transactions")
    parser.add_argument("--max-pages", type=positive_int, default=5)
    parser.add_argument("--page-size", type=positive_int, default=100, help="rows per API page")
    parser.add_argument("--rate", type=positive_float, default=3.0, help="maximum API calls per second")
    parser.add_argument("--timeout", type=positive_float, default=12.0, help="read timeout in seconds")
    parser.add_argument("--connect-timeout", type=positive_float, default=5.0, help="connect timeout in seconds")
    parser.add_argument("--retries", type=non_negative_int, default=4)
    parser.add_argument("--workers", type=positive_int, default=3, help="parallel API worker threads")
    parser.add_argument("--cache-ttl", type=non_negative_int, default=300, help="transaction cache TTL")
    parser.add_argument("--cache-dir", type=Path, default=Path(".cache_eth"))
    parser.add_argument("--no-cache", action="store_true")
    parser.add_argument("--no-price", action="store_true", help="skip ETH/USD request")
    parser.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--version", action="version", version=f"%(prog)s {APP_VERSION}")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    try:
        parser = build_parser()
    except ValidationError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )

    # urllib3 DEBUG messages include request URLs, which contain the API key.
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    api_key = getattr(args, "apikey", os.getenv("ETHERSCAN_API_KEY"))
    if not api_key or not api_key.strip():
        parser.error("missing API key: use --apikey or ETHERSCAN_API_KEY")

    try:
        address = validate_address(args.address)
        native_symbol = args.native_symbol.strip().upper()
        if not native_symbol or len(native_symbol) > 12:
            raise ValidationError("native symbol must contain 1 to 12 characters")

        base_url = validate_base_url(args.base_url)
        if args.chain_id <= 0:
            raise ValidationError("chain ID must be greater than zero")
        if args.page_size > 10000:
            LOG.warning("Clamping --page-size from %d to 10000", args.page_size)

        settings = Settings(
            base_url=base_url,
            chain_id=args.chain_id,
            timeout=args.timeout,
            connect_timeout=args.connect_timeout,
            retries=args.retries,
            rate_limit=args.rate,
            cache_dir=args.cache_dir.expanduser(),
            cache_ttl=args.cache_ttl,
            max_pages=args.max_pages,
            page_size=min(args.page_size, 10000),
            no_cache=args.no_cache,
        )
        stop_event = threading.Event()
        client = EtherscanClient(api_key.strip(), settings, stop_event=stop_event)

        tasks: dict[str, Callable[[], Any]] = {
            "balance": lambda: client.balance(address),
            "transactions": lambda: client.transactions(address, args.count),
        }
        # Do not present Ethereum's price as the native-token price on other chains.
        if not args.no_price and settings.chain_id == 1:
            tasks["price"] = client.eth_price
        elif not args.no_price:
            LOG.info("Skipping ETH/USD price on chain ID %d; use --no-price to silence", settings.chain_id)

        try:
            result = run_parallel(tasks, workers=args.workers, stop_event=stop_event)
        finally:
            client.close()
        tx_result = result.get("transactions", TaskResult(error="missing result"))
        raw_transactions = tx_result.value if tx_result.ok and isinstance(tx_result.value, list) else []
        views = normalize_transactions(raw_transactions, address)
        stats = summarize(views)

        errors = {key: item.error for key, item in result.items() if item.error is not None}
        if client.transactions_error is not None:
            errors["transactions"] = client.transactions_error
        metrics = client.metrics()

        if args.json:
            document = {
                "schema_version": 1,
                "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "address": address,
                "chain_id": settings.chain_id,
                "native_symbol": native_symbol,
                "native_balance": decimal_or_none(result.get("balance", TaskResult()).value),
                "eth_usd": decimal_or_none(result.get("price", TaskResult()).value),
                "sample": {
                    "transaction_count": len(views),
                    "requested_count": args.count,
                    "successful_count": stats["successful"],
                    "failed_count": stats["failed"],
                    "unknown_count": stats["unknown"],
                    "truncated": client.transactions_truncated,
                    "received_native": decimal_text(stats["received"]),
                    "sent_native": decimal_text(stats["sent"]),
                    "fees_native": decimal_text(stats["fees"]),
                    "net_native": decimal_text(stats["net"]),
                },
                "transactions": [tx.to_json() for tx in views],
                "metrics": metrics,
                "errors": errors,
                "partial": bool(errors) or client.transactions_truncated,
            }
            print(json.dumps(document, ensure_ascii=True, indent=2, allow_nan=False))
        else:
            render_text(
                address=address,
                chain_id=settings.chain_id,
                native_symbol=native_symbol,
                balance=result.get("balance", TaskResult()).value,
                eth_price=result.get("price", TaskResult()).value,
                views=views,
                summary=stats,
                errors=errors,
                metrics=metrics,
                truncated=client.transactions_truncated,
                requested_count=args.count,
            )

        core_ok = (
            result.get("balance", TaskResult(error="missing")).ok
            and result.get("transactions", TaskResult(error="missing")).ok
            and client.transactions_error is None
            and not client.transactions_truncated
        )
        return 0 if core_ok else 2

    except (ValidationError, EtherscanError) as exc:
        LOG.error("%s", exc)
        return 2
    except KeyboardInterrupt:
        LOG.warning("Interrupted")
        return 130


def decimal_or_none(value: Any) -> Optional[str]:
    return decimal_text(value) if isinstance(value, Decimal) else None


if __name__ == "__main__":
    sys.exit(main())
