#!/usr/bin/env python3
"""BELLEZE DTC Operations Dashboard — Enterprise Data MCP Sync Pipeline.

Pulls verified, zero-PII BELLEZE DTC datasets from the authorized Enterprise Data
Remote MCP (Profit Tier) for Q4 2026 (2026-10-01 through latest closed day, plus
15-day pre-Q4 baseline from 2026-09-15) and compiles `data/belleze-dtc-snapshot.json`.

Security & Data Governance:
- Credentials are read in memory ONLY from `EDP_MCP_TOKEN` / `EDP_MCP_URL` env vars
  or `~/.gemini/enterprise_mcp/credentials.json` (never committed or echoed).
- Strict TLS verification is enforced; tokens are scrubbed from any error message.
- Ordinary (`profit_excel_standard`) and Wholesale (`profit_excel_wholesale`) profit
  tables are NEVER summed together; both are reported separately.
- Zero fabrication: metrics unavailable in MCP (e.g. Microsoft Clarity rage/dead
  clicks, granular homepage banner/filter click tracking) are flagged explicitly in
  `meta.data_gaps` instead of being simulated.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

DEFAULT_MCP_URL = "https://win-fq44esk16v9.tail4bfe1d.ts.net/mcp"
DEFAULT_CREDS_PATH = Path.home() / ".gemini" / "enterprise_mcp" / "credentials.json"
PROTOCOL_VERSION = "2025-03-26"

ACCOUNT_SHOPIFY = "shopify:belleze-home.myshopify.com"
ACCOUNT_GA4 = "ga4:belleze"
ACCOUNT_KLAVIYO = "klaviyo:belleze"
ACCOUNT_GSC = "gsc:belleze"

DATE_START = "2026-10-01"
DATE_END = "2026-12-29"
BASELINE_START = "2026-09-15"
GSC_END = "2026-12-27"

WINDOWS = {
    "q4_total": ("2026-10-01", "2026-12-29", "Q4 累计 (10/1–12/29)"),
    "2026-10": ("2026-10-01", "2026-10-31", "2026年10月"),
    "2026-11": ("2026-11-01", "2026-11-30", "2026年11月 (含黑五)"),
    "2026-12": ("2026-12-01", "2026-12-29", "2026年12月 (截至29日)"),
    "bfcm": ("2026-11-20", "2026-12-03", "黑五网一核心窗 (11/20–12/3)"),
}

CAMPAIGN_WAVES = [
    {
        "id": "oct_columbus",
        "name": "10月秋促 / Columbus Day",
        "start": "2026-10-08",
        "end": "2026-10-14",
        "mechanism": "秋季主题折扣 / 站内优惠码",
    },
    {
        "id": "oct_halloween",
        "name": "万圣节 & 月末冲刺",
        "start": "2026-10-28",
        "end": "2026-11-02",
        "mechanism": "节日限时折扣 + 邮件促活",
    },
    {
        "id": "nov_pre_bf",
        "name": "Pre-BFCM 黑五预热期",
        "start": "2026-11-12",
        "end": "2026-11-23",
        "mechanism": "早鸟优惠 + 阶梯满减预热",
    },
    {
        "id": "nov_bfcm_peak",
        "name": "黑五网一主峰 BFCM Peak",
        "start": "2026-11-24",
        "end": "2026-12-02",
        "mechanism": "全站大促主峰 + 自动折扣叠加码",
    },
    {
        "id": "dec_holiday",
        "name": "双十二 / 圣诞礼季大促",
        "start": "2026-12-08",
        "end": "2026-12-16",
        "mechanism": "圣诞交付截止前冲刺促销",
    },
    {
        "id": "dec_yearend",
        "name": "圣诞后 / 年末清仓",
        "start": "2026-12-21",
        "end": "2026-12-29",
        "mechanism": "年末库存出清 + 节后返场",
    },
]


def _f(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(Decimal(str(val)))
    except (InvalidOperation, ValueError, TypeError):
        return default


def _i(val: Any, default: int = 0) -> int:
    if val is None or val == "":
        return default
    try:
        return int(round(float(Decimal(str(val)))))
    except (InvalidOperation, ValueError, TypeError):
        return default


def _safe_div(num: float, den: float) -> float | None:
    if den is None or den == 0:
        return None
    return round(num / den, 6)


def _r2(val: float | None) -> float | None:
    return None if val is None else round(val, 2)


def _r4(val: float | None) -> float | None:
    return None if val is None else round(val, 4)


def _load_credentials() -> tuple[str, str]:
    env_token = os.environ.get("EDP_MCP_TOKEN", "").strip()
    env_auth = os.environ.get("EDP_MCP_AUTHORIZATION", "").strip()
    env_url = os.environ.get("EDP_MCP_URL", "").strip()

    if env_auth or env_token:
        url = env_url or DEFAULT_MCP_URL
        raw = env_auth or env_token
        auth = raw if raw.lower().startswith("bearer ") else f"Bearer {raw}"
        return url, auth

    if DEFAULT_CREDS_PATH.is_file():
        data = json.loads(DEFAULT_CREDS_PATH.read_text(encoding="utf-8"))
        mcp = (data.get("profiles") or {}).get("mcp") or {}
        url = str(mcp.get("url") or DEFAULT_MCP_URL)
        auth = str((mcp.get("http_headers") or {}).get("Authorization") or "")
        if auth:
            return url, auth

    raise RuntimeError(
        "Missing Enterprise MCP credentials. Set EDP_MCP_TOKEN env var or configure ~/.gemini/enterprise_mcp/credentials.json"
    )


class MCPClient:
    """Minimal Streamable HTTP MCP client with TLS verification & token redaction."""

    def __init__(self, url: str, auth_header: str, timeout: int = 60) -> None:
        self.url = url
        self.auth_header = auth_header
        self.timeout = timeout
        self.session_id: str | None = None
        self._req_id = 0
        self._ssl = ssl.create_default_context()

    def _redact(self, text: str) -> str:
        bare = self.auth_header[7:].strip() if self.auth_header.lower().startswith("bearer ") else self.auth_header
        out = text.replace(self.auth_header, "[REDACTED]")
        if bare and len(bare) >= 6:
            out = out.replace(bare, "[REDACTED]")
        return out

    def _post(self, payload: dict[str, Any], expect_response: bool = True) -> dict[str, Any] | None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": "belleze-dtc-sync/1.0",
            "Authorization": self.auth_header,
        }
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id

        req = urllib.request.Request(self.url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=self._ssl) as resp:
                sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
                if sid:
                    self.session_id = sid
                status = resp.status
                ctype = (resp.headers.get("Content-Type") or "").lower()
                raw = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            err = exc.read().decode("utf-8", errors="replace")[:300]
            raise RuntimeError(f"HTTP {exc.code}: {self._redact(err)}") from None
        except urllib.error.URLError as exc:
            raise RuntimeError(f"Network error: {self._redact(str(exc.reason))}") from None

        if not expect_response or status == 202 or not raw.strip():
            return None

        target_id = payload.get("id")
        if "text/event-stream" in ctype or raw.lstrip().startswith(("event:", "data:")):
            msgs: list[dict[str, Any]] = []
            buf: list[str] = []
            for line in raw.splitlines():
                if line.startswith("data:"):
                    buf.append(line[5:].lstrip(" "))
                elif line.strip() == "" and buf:
                    s = "\n".join(buf).strip()
                    buf = []
                    if s and s != "[DONE]":
                        try:
                            msgs.append(json.loads(s))
                        except json.JSONDecodeError:
                            pass
            if buf:
                s = "\n".join(buf).strip()
                if s and s != "[DONE]":
                    try:
                        msgs.append(json.loads(s))
                    except json.JSONDecodeError:
                        pass
            for m in reversed(msgs):
                if target_id is not None and m.get("id") == target_id:
                    return m
            return msgs[-1] if msgs else None
        return json.loads(raw)

    def init(self) -> None:
        self._req_id += 1
        resp = self._post(
            {
                "jsonrpc": "2.0",
                "id": self._req_id,
                "method": "initialize",
                "params": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "belleze-dtc-sync", "version": "1.0.0"},
                },
            }
        )
        if not resp or "error" in resp:
            raise RuntimeError(f"MCP initialize failed: {resp}")
        try:
            self._post({"jsonrpc": "2.0", "method": "notifications/initialized"}, expect_response=False)
        except Exception:
            pass

    def call(self, tool: str, args: dict[str, Any], retries: int = 2) -> dict[str, Any]:
        last_err: str | None = None
        for attempt in range(retries + 1):
            try:
                if not self.session_id:
                    self.init()
                self._req_id += 1
                resp = self._post(
                    {
                        "jsonrpc": "2.0",
                        "id": self._req_id,
                        "method": "tools/call",
                        "params": {"name": tool, "arguments": args},
                    }
                )
                if not resp or "error" in resp:
                    raise RuntimeError(f"RPC error calling {tool}: {(resp or {}).get('error')}")
                result = resp.get("result") or {}
                for c in result.get("content") or []:
                    if c.get("type") == "text":
                        try:
                            parsed = json.loads(c["text"])
                            if parsed.get("ok") is False and (parsed.get("error") or {}).get("retryable"):
                                last_err = str(parsed.get("error"))
                                time.sleep(1.5 * (attempt + 1))
                                continue
                            return parsed
                        except json.JSONDecodeError:
                            return {"ok": True, "raw_text": c["text"]}
                return {"ok": True, "data": result}
            except Exception as exc:
                last_err = str(exc)
                self.session_id = None
                time.sleep(1.5 * (attempt + 1))
        return {"ok": False, "error": {"message": last_err or "unknown error"}}


def fetch_paginated(
    url: str,
    auth: str,
    tool: str,
    base_args: dict[str, Any],
    items_key: str,
    cursor_param: str = "cursor",
    max_pages: int = 30,
    label: str = "",
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    client = MCPClient(url, auth, timeout=60)
    client.init()
    all_items: list[dict[str, Any]] = []
    meta_data: dict[str, Any] = {}
    cursor: str | None = None
    seen: set[str] = set()
    tag = label or tool
    for page_i in range(1, max_pages + 1):
        args = dict(base_args)
        if cursor:
            args[cursor_param] = cursor
        res = client.call(tool, args)
        if not res.get("ok"):
            if not meta_data:
                meta_data = {"error": res.get("error")}
            print(f"    [{tag}] page {page_i} stopped: {(res.get('error') or {}).get('message', '')[:70]}", flush=True)
            break
        data = res.get("data") or {}
        if not meta_data:
            meta_data = {k: v for k, v in data.items() if k != items_key}
        batch = data.get(items_key) or []
        all_items.extend(batch)
        nxt = data.get("next_cursor") or (res.get("meta") or {}).get("next_cursor")
        print(f"    [{tag}] page {page_i}: +{len(batch)} (total={len(all_items)}, more={bool(nxt)})", flush=True)
        if not nxt or nxt in seen or not batch:
            break
        seen.add(nxt)
        cursor = nxt
    return all_items, meta_data


def fetch_shopify_behavior_q4(
    url: str, auth: str, report: str, min_month: str = "2026-10", max_pages: int = 6, limit: int = 200
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch 2026-10+ rows from get_shopify_behavior (sorted ascending by month, desc by sessions within month)."""
    client = MCPClient(url, auth, timeout=60)
    client.init()
    first = client.call(
        "get_shopify_behavior",
        {
            "account_key": ACCOUNT_SHOPIFY,
            "report": report,
            "limit": 1,
            "offset": 0,
            "user_question": f"BELLEZE Shopify behavior {report} total count",
        },
    )
    if not first.get("ok"):
        return [], {"error": first.get("error")}
    fdata = first.get("data") or {}
    total = _i(fdata.get("total_groups"))
    meta = {k: v for k, v in fdata.items() if k != "items"}

    def _find_month_start(target_ym: str, lo_hint: int = 0) -> int:
        lo, hi = max(0, lo_hint), max(0, total - 1)
        ans = total
        for _ in range(9):  # ~150-row precision over last 35% of dataset -> ~6-8 fast calls
            if hi - lo <= 160:
                ans = lo
                break
            mid = (lo + hi) // 2
            probe = client.call(
                "get_shopify_behavior",
                {
                    "account_key": ACCOUNT_SHOPIFY,
                    "report": report,
                    "limit": 1,
                    "offset": mid,
                    "user_question": f"BELLEZE Shopify behavior {report} locate {target_ym}",
                },
            )
            pitems = ((probe.get("data") or {}).get("items") or [])
            if not pitems:
                hi = mid - 1
                continue
            pm = str(pitems[0].get("month") or "")[:7]
            if pm < target_ym:
                lo = mid + 1
            else:
                ans = mid
                hi = mid - 1
        return ans

    # For landing_pages (sorted by month ASC, landing_page_path ASC), 2026-10..2026-12 is the final ~4,200 rows!
    # Fetch those ~21 pages across 3 parallel chunks to capture 100% of Q4 /, /collections/*, and /products/* pages.
    if report == "landing_pages" and total > 1000:
        tail_start = max(0, total - 4400)
        offsets = list(range(tail_start, total, limit))

        def _fetch_chunk(off_list: list[int]) -> list[dict[str, Any]]:
            c = MCPClient(url, auth, timeout=60)
            c.init()
            out: list[dict[str, Any]] = []
            for off in off_list:
                res = c.call(
                    "get_shopify_behavior",
                    {
                        "account_key": ACCOUNT_SHOPIFY,
                        "report": "landing_pages",
                        "limit": limit,
                        "offset": off,
                        "user_question": "BELLEZE Shopify Q4 full landing pages",
                    },
                )
                for it in ((res.get("data") or {}).get("items") or []):
                    if str(it.get("month") or "")[:7] >= min_month:
                        out.append(it)
            return out

        chunks = [offsets[i::3] for i in range(3)]
        items: list[dict[str, Any]] = []
        with ThreadPoolExecutor(max_workers=3) as sub_ex:
            for res_chunk in sub_ex.map(_fetch_chunk, chunks):
                items.extend(res_chunk)
        print(f"    [beh_lp] full Q4 tail ({tail_start}..{total}): {len(items)} Q4 rows", flush=True)
        return items, meta

    start_offset = 0 if total <= 400 else max(0, _find_month_start(min_month, lo_hint=int(total * 0.65)))
    items = []
    offset = start_offset
    for _ in range(max_pages):
        res = client.call(
            "get_shopify_behavior",
            {
                "account_key": ACCOUNT_SHOPIFY,
                "report": report,
                "limit": limit,
                "offset": offset,
                "user_question": f"BELLEZE Shopify behavior {report} Q4",
            },
        )
        if not res.get("ok"):
            break
        data = res.get("data") or {}
        batch = data.get("items") or []
        for it in batch:
            if str(it.get("month") or "")[:7] >= min_month or report == "funnel":
                items.append(it)
        next_off = data.get("next_offset")
        if next_off is None or next_off <= offset or not batch:
            break
        offset = int(next_off)
    print(f"    [beh_{report}] done: {len(items)} rows", flush=True)
    return items, meta


def _date_list(start: str, end: str) -> list[str]:
    d0 = datetime.strptime(start, "%Y-%m-%d").date()
    d1 = datetime.strptime(end, "%Y-%m-%d").date()
    out = []
    cur = d0
    while cur <= d1:
        out.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return out


def _in_range(day: str, start: str, end: str) -> bool:
    return start <= day <= end


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * pct
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return s[int(k)]
    return s[f] * (c - k) + s[c] * (k - f)


def sync_all(output_path: Path) -> dict[str, Any]:
    t0 = time.time()
    url, auth = _load_credentials()
    print("[1/5] Pulling core BELLEZE DTC, GA4, Shopify, Klaviyo, GSC, SEO & Profit datasets in parallel...")

    def run_single(task: tuple[str, str, dict[str, Any]]) -> tuple[str, dict[str, Any]]:
        label, tool, args = task
        c = MCPClient(url, auth, timeout=75)
        res = c.call(tool, args)
        status = "OK" if res.get("ok") else f"ERR: {(res.get('error') or {}).get('message', '')[:80]}"
        print(f"  - {label}: {status}")
        return label, res

    single_tasks: list[tuple[str, str, dict[str, Any]]] = [
        ("dtc_monthly", "get_belleze_dtc_performance", {"start_date": DATE_START, "end_date": DATE_END, "group_by": "month", "user_question": "BELLEZE DTC monthly Q4 2026"}),
        ("dtc_daily", "get_belleze_dtc_performance", {"start_date": BASELINE_START, "end_date": DATE_END, "group_by": "day", "limit": 200, "user_question": "BELLEZE DTC daily Sep 15 - Dec 29 2026"}),
        # GA4 daily raw & filtered + checkout daily
        ("ga4_daily_raw", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": BASELINE_START, "date_end": DATE_END, "view": "daily", "traffic": "raw", "limit": 200, "user_question": "BELLEZE GA4 daily raw"}),
        ("ga4_daily_filtered", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": BASELINE_START, "date_end": DATE_END, "view": "daily", "traffic": "filtered", "limit": 200, "user_question": "BELLEZE GA4 daily filtered"}),
        ("ga4_checkout_daily", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": BASELINE_START, "date_end": DATE_END, "view": "checkout_daily", "limit": 200, "user_question": "BELLEZE GA4 checkout daily"}),
        # GA4 per-window slices (q4_total, 2026-10, 2026-11, 2026-12, bfcm)
        *[
            (f"ga4_ch_raw_{wk}", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": ds, "date_end": de, "view": "channel", "traffic": "raw", "limit": 50, "user_question": f"BELLEZE GA4 channel raw {wk}"})
            for wk, (ds, de, _) in WINDOWS.items()
        ],
        *[
            (f"ga4_ch_flt_{wk}", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": ds, "date_end": de, "view": "channel", "traffic": "filtered", "limit": 50, "user_question": f"BELLEZE GA4 channel filtered {wk}"})
            for wk, (ds, de, _) in WINDOWS.items()
        ],
        *[
            (f"ga4_dev_raw_{wk}", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": ds, "date_end": de, "view": "device", "traffic": "raw", "user_question": f"BELLEZE GA4 device raw {wk}"})
            for wk, (ds, de, _) in WINDOWS.items()
        ],
        *[
            (f"ga4_dev_flt_{wk}", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": ds, "date_end": de, "view": "device", "traffic": "filtered", "user_question": f"BELLEZE GA4 device filtered {wk}"})
            for wk, (ds, de, _) in WINDOWS.items()
        ],
        *[
            (f"ga4_sm_flt_{wk}", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": ds, "date_end": de, "view": "source_medium", "traffic": "filtered", "limit": 40, "user_question": f"BELLEZE GA4 source/medium {wk}"})
            for wk, (ds, de, _) in WINDOWS.items()
        ],
        *[
            (f"ga4_events_{wk}", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": ds, "date_end": de, "view": "events", "traffic": "raw", "limit": 60, "user_question": f"BELLEZE GA4 events {wk}"})
            for wk, (ds, de, _) in WINDOWS.items()
        ],
        ("ga4_pdp_atc_q4", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": DATE_START, "date_end": DATE_END, "view": "pdp_atc", "limit": 200, "user_question": "BELLEZE GA4 PDP ATC Q4"}),
        ("ga4_atc_pages_q4", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": DATE_START, "date_end": DATE_END, "view": "atc_pages", "limit": 100, "user_question": "BELLEZE GA4 ATC pages Q4"}),
        # Shopify Geo, Repurchase, Attribution, Site Search, Catalog Summary, Site Changes
        ("shopify_geo", "get_shopify_geo_monthly", {"brand": "BELLEZE", "month_start": "2026-10", "month_end": "2026-12", "view": "both", "include_mtd": True, "user_question": "BELLEZE US geo Q4"}),
        ("repurchase", "get_shopify_repurchase_rate", {"account_key": ACCOUNT_SHOPIFY, "date_start": DATE_START, "date_end": DATE_END, "group_by": "month", "user_question": "BELLEZE returning customer rate Q4"}),
        ("order_attr_ch", "get_shopify_order_attribution", {"account_key": ACCOUNT_SHOPIFY, "date_start": DATE_START, "date_end": DATE_END, "view": "channel_summary", "user_question": "BELLEZE order attribution Q4"}),
        ("order_attr_utm", "get_shopify_order_attribution", {"account_key": ACCOUNT_SHOPIFY, "date_start": DATE_START, "date_end": DATE_END, "view": "utm_campaigns", "limit": 50, "user_question": "BELLEZE UTM campaigns Q4"}),
        ("align_attr_dec", "get_align_attribution", {"account_key": ACCOUNT_SHOPIFY, "date_start": "2026-12-01", "date_end": DATE_END, "view": "channel_summary", "model_id": "last_click", "user_question": "BELLEZE Align v2 attribution Dec"}),
        ("site_search_all", "get_shopify_site_search", {"account_key": ACCOUNT_SHOPIFY, "date_start": DATE_START, "date_end": DATE_END, "report": "searches", "group_by": "query", "result_filter": "all", "limit": 60, "user_question": "BELLEZE top search queries Q4"}),
        ("site_search_nores", "get_shopify_site_search", {"account_key": ACCOUNT_SHOPIFY, "date_start": DATE_START, "date_end": DATE_END, "report": "searches", "group_by": "query", "result_filter": "no_results", "limit": 60, "user_question": "BELLEZE zero result searches Q4"}),
        ("site_search_clicks", "get_shopify_site_search", {"account_key": ACCOUNT_SHOPIFY, "date_start": DATE_START, "date_end": DATE_END, "report": "search_queries", "group_by": "query", "limit": 60, "user_question": "BELLEZE search query clicks Q4"}),
        ("site_search_monthly", "get_shopify_site_search", {"account_key": ACCOUNT_SHOPIFY, "date_start": DATE_START, "date_end": DATE_END, "report": "searches", "group_by": "month", "result_filter": "all", "user_question": "BELLEZE monthly site search Q4"}),
        ("catalog_summary", "get_shopify_catalog_summary", {"account_key": ACCOUNT_SHOPIFY, "user_question": "BELLEZE catalog and discount rules summary"}),
        ("website_changes", "get_shopify_website_changes", {"account_key": ACCOUNT_SHOPIFY, "limit": 40, "user_question": "BELLEZE website changes"}),
        ("rollouts", "get_shopify_rollouts", {"account_key": ACCOUNT_SHOPIFY, "limit": 30, "user_question": "BELLEZE rollouts"}),
        # Klaviyo exact published Q4 partitions
        ("klaviyo_oct_camps", "get_klaviyo_report", {"account_key": ACCOUNT_KLAVIYO, "date_start": "2026-10-02", "date_end": "2026-11-01", "view": "campaigns", "user_question": "BELLEZE Klaviyo Oct campaigns"}),
        ("klaviyo_nov_camps", "get_klaviyo_report", {"account_key": ACCOUNT_KLAVIYO, "date_start": "2026-11-01", "date_end": "2026-11-30", "view": "campaigns", "user_question": "BELLEZE Klaviyo Nov campaigns"}),
        ("klaviyo_dec_camps", "get_klaviyo_report", {"account_key": ACCOUNT_KLAVIYO, "date_start": "2026-12-01", "date_end": DATE_END, "view": "campaigns", "user_question": "BELLEZE Klaviyo Dec campaigns"}),
        ("klaviyo_oct_flows", "get_klaviyo_report", {"account_key": ACCOUNT_KLAVIYO, "date_start": "2026-10-02", "date_end": "2026-11-01", "view": "flows", "user_question": "BELLEZE Klaviyo Oct flows"}),
        ("klaviyo_nov_flows", "get_klaviyo_report", {"account_key": ACCOUNT_KLAVIYO, "date_start": "2026-11-01", "date_end": "2026-11-30", "view": "flows", "user_question": "BELLEZE Klaviyo Nov flows"}),
        ("klaviyo_dec_flows", "get_klaviyo_report", {"account_key": ACCOUNT_KLAVIYO, "date_start": "2026-12-01", "date_end": DATE_END, "view": "flows", "user_question": "BELLEZE Klaviyo Dec flows"}),
        # GSC + DataForSEO Lighthouse & OnPage + US Calendar
        ("gsc_monthly", "get_google_search_console", {"account_key": ACCOUNT_GSC, "date_start": DATE_START, "date_end": GSC_END, "group_by": "month", "user_question": "BELLEZE GSC monthly Q4"}),
        ("gsc_queries", "get_google_search_console_queries", {"account_key": ACCOUNT_GSC, "date_start": "2026-12-01", "date_end": GSC_END, "limit": 25, "user_question": "BELLEZE GSC top queries Dec"}),
        ("lighthouse", "query_dataforseo_backlinks_and_onpage", {"domain": "lighthouse", "brand": "BELLEZE", "limit": 20, "user_question": "BELLEZE Lighthouse CWV"}),
        ("onpage_slow", "query_dataforseo_backlinks_and_onpage", {"domain": "onpage_pages", "brand": "BELLEZE", "sort_by": "load_time_desc", "limit": 100, "user_question": "BELLEZE OnPage speed and issues"}),
        ("us_calendar", "get_us_consumer_calendar", {"date_start": BASELINE_START, "date_end": "2026-12-31", "view": "daily", "only_holidays": True, "user_question": "US holiday calendar Q4 2026"}),
        # Per-month GA4 PDP Add-to-Cart events
        ("ga4_pdp_atc_2026-10", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": "2026-10-01", "date_end": "2026-10-31", "view": "pdp_atc", "limit": 200, "user_question": "BELLEZE GA4 PDP ATC Oct"}),
        ("ga4_pdp_atc_2026-11", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": "2026-11-01", "date_end": "2026-11-30", "view": "pdp_atc", "limit": 200, "user_question": "BELLEZE GA4 PDP ATC Nov"}),
        ("ga4_pdp_atc_2026-12", "get_ga4_report", {"account_key": ACCOUNT_GA4, "date_start": "2026-12-01", "date_end": DATE_END, "view": "pdp_atc", "limit": 200, "user_question": "BELLEZE GA4 PDP ATC Dec"}),
        # Official Profit Tables (Standard & Wholesale separately + Dec MSKU Cost)
        ("profit_std_plat", "get_profit_summary", {"dataset_id": "profit_excel_standard", "brand": "Belleze", "platform": "Shopify", "date_start": "2026-10-01", "date_end": "2026-11-30", "group_by": "platform,month", "user_question": "BELLEZE Shopify standard profit Oct-Nov"}),
        ("profit_wh_plat", "get_profit_summary", {"dataset_id": "profit_excel_wholesale", "brand": "Belleze", "platform": "Shopify", "date_start": "2026-10-01", "date_end": "2026-11-30", "group_by": "platform,month", "user_question": "BELLEZE Shopify wholesale profit Oct-Nov"}),
        ("profit_std_cat", "get_profit_summary", {"dataset_id": "profit_excel_standard", "brand": "Belleze", "platform": "Shopify", "date_start": "2026-10-01", "date_end": "2026-11-30", "group_by": "category,month", "user_question": "BELLEZE Shopify standard profit by category Oct-Nov"}),
        ("profit_dec_cost", "get_monthly_cost_profit", {"month": "2026-12", "brand": "BELLEZE", "platform": "Shopify", "user_question": "BELLEZE Shopify Dec cost profit"}),
    ]

    raw: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(run_single, t) for t in single_tasks]
        for f in as_completed(futs):
            k, v = f.result()
            raw[k] = v

    print("[2/5] Paginating Shopify orders (2026-09-15..2026-12-29), active catalog, behavior & Attribuly sample...", flush=True)
    with ThreadPoolExecutor(max_workers=4) as ex:
        fut_orders = ex.submit(
            fetch_paginated,
            url,
            auth,
            "get_shopify_orders_detail",
            {
                "account_key": ACCOUNT_SHOPIFY,
                "view": "orders",
                "date_start": BASELINE_START,
                "date_end": DATE_END,
                "include_cancelled": True,
                "include_test": False,
                "limit": 200,
                "user_question": "BELLEZE full orders Sep 15 - Dec 29 2026",
            },
            "orders",
            "cursor",
            12,
            "orders",
        )
        fut_catalog = ex.submit(
            fetch_paginated,
            url,
            auth,
            "get_shopify_product_catalog",
            {
                "account_key": ACCOUNT_SHOPIFY,
                "view": "sku_list",
                "status": "ACTIVE",
                "presence": "current_only",
                "limit": 200,
                "user_question": "BELLEZE active product catalog",
            },
            "items",
            "cursor",
            8,
            "catalog",
        )
        fut_attr_prod_nov = ex.submit(
            fetch_paginated,
            url,
            auth,
            "get_attribuly_funnel_and_products",
            {
                "account_key": ACCOUNT_SHOPIFY,
                "date_start": "2026-11-27",
                "date_end": "2026-11-30",
                "domain": "product_funnel",
                "limit": 200,
                "user_question": "BELLEZE Attribuly product funnel BFCM",
            },
            "rows",
            "cursor",
            2,
            "attr_bfcm",
        )
        fut_attr_prod_dec = ex.submit(
            fetch_paginated,
            url,
            auth,
            "get_attribuly_funnel_and_products",
            {
                "account_key": ACCOUNT_SHOPIFY,
                "date_start": "2026-12-26",
                "date_end": DATE_END,
                "domain": "product_funnel",
                "limit": 200,
                "user_question": "BELLEZE Attribuly product funnel Dec",
            },
            "rows",
            "cursor",
            2,
            "attr_dec",
        )
        fut_beh_funnel = ex.submit(fetch_shopify_behavior_q4, url, auth, "funnel", "2026-08", 2, 100)
        fut_beh_dev = ex.submit(fetch_shopify_behavior_q4, url, auth, "device", "2026-10", 2, 200)
        fut_beh_lp = ex.submit(fetch_shopify_behavior_q4, url, auth, "landing_pages", "2026-10", 6, 200)

        orders_list, orders_meta = fut_orders.result()
        catalog_items, catalog_meta = fut_catalog.result()
        ap_nov, _ = fut_attr_prod_nov.result()
        ap_dec, _ = fut_attr_prod_dec.result()
        attr_prod_rows = ap_nov + ap_dec
        attr_lp_rows: list[dict[str, Any]] = []
        beh_funnel_items, beh_funnel_meta = fut_beh_funnel.result()
        beh_dev_items, _ = fut_beh_dev.result()
        beh_lp_items, _ = fut_beh_lp.result()

    print(
        f"  - Paginated counts: orders={len(orders_list)}, catalog={len(catalog_items)}, "
        f"attr_prod_rows={len(attr_prod_rows)} (bfcm={len(ap_nov)}, dec={len(ap_dec)}), "
        f"beh_funnel={len(beh_funnel_items)}, beh_lp={len(beh_lp_items)}",
        flush=True,
    )

    print("[3/5] Processing Catalog, Orders, Daily Series, and Official Profit Tables...")
    # Build product catalog lookup by product_id and SKU and handle
    prod_by_id: dict[str, dict[str, Any]] = {}
    prod_by_sku: dict[str, dict[str, Any]] = {}
    prod_by_handle: dict[str, dict[str, Any]] = {}
    for item in catalog_items:
        pid = str(item.get("product_id") or "").split("/")[-1]
        sku = str(item.get("sku") or "").strip()
        handle = str(item.get("product_handle") or item.get("handle") or "").strip().lower()
        ptype = str(item.get("product_type") or "Uncategorized").strip() or "Uncategorized"
        info = {
            "product_id": pid,
            "title": str(item.get("product_title") or item.get("title") or ""),
            "handle": handle,
            "product_type": ptype,
            "status": str(item.get("product_status") or item.get("status") or ""),
            "price": _f(item.get("price") or item.get("variant_price")),
            "sku": sku,
            "collections": item.get("collections") or [],
        }
        if pid and pid not in prod_by_id:
            prod_by_id[pid] = info
        if sku and sku not in prod_by_sku:
            prod_by_sku[sku] = info
        if handle and handle not in prod_by_handle:
            prod_by_handle[handle] = info

    # Parse OnPage DataForSEO by URL path
    onpage_by_path: dict[str, dict[str, Any]] = {}
    onpage_all_items = ((raw.get("onpage_slow") or {}).get("data") or {}).get("items") or []
    for op in onpage_all_items:
        u = str(op.get("url") or "")
        path = urllib.parse.urlparse(u).path.rstrip("/").lower() or "/"
        onpage_by_path[path] = {
            "url": u,
            "status_code": op.get("status_code"),
            "onpage_score": op.get("onpage_score"),
            "load_time_ms": op.get("load_time_ms"),
            "is_broken": op.get("is_broken"),
            "is_redirect": op.get("is_redirect"),
            "issues": op.get("issues") or [],
            "title": op.get("title"),
        }

    # Parse US holiday calendar
    holidays_by_day: dict[str, list[str]] = defaultdict(list)
    cal_rows = ((raw.get("us_calendar") or {}).get("data") or {}).get("rows") or ((raw.get("us_calendar") or {}).get("data") or {}).get("items") or []
    for r in cal_rows:
        d = str(r.get("date") or r.get("calendar_date") or "")[:10]
        label = r.get("holiday_name") or r.get("event_name") or r.get("label") or r.get("name")
        if d and label:
            holidays_by_day[d].append(str(label))

    # Parse Official Profit Tables (Standard & Wholesale separately + Dec MSKU cost)
    profit_std_months: dict[str, dict[str, float]] = {}
    profit_wh_months: dict[str, dict[str, float]] = {}
    for target, key in [(profit_std_months, "profit_std_plat"), (profit_wh_months, "profit_wh_plat")]:
        items = ((raw.get(key) or {}).get("data") or {}).get("items") or []
        if items:
            for g in items[0].get("groups") or []:
                mon = (g.get("dimensions") or {}).get("month", {}).get("value")
                plat = (g.get("dimensions") or {}).get("platform", {}).get("value")
                if mon and plat == "Shopify":
                    m = g.get("metrics") or {}
                    net_sales = _f((m.get("net_sales_amount") or {}).get("source_sum"))
                    prof = _f((m.get("profit") or {}).get("source_sum"))
                    purchase = _f((m.get("purchase") or {}).get("source_sum"))
                    sea = _f((m.get("sea_freight") or {}).get("source_sum"))
                    ship = _f((m.get("shipping") or {}).get("source_sum"))
                    comm = _f((m.get("commission") or {}).get("source_sum"))
                    ads = abs(_f((m.get("advertising") or {}).get("source_sum")))
                    op_cost = abs(_f((m.get("op") or {}).get("source_sum")))
                    qty = _i((m.get("net_sales_qty") or {}).get("source_sum"))
                    cogs_var = purchase + sea + ship + comm
                    target[mon] = {
                        "month": mon,
                        "net_sales_usd": _r2(net_sales),
                        "net_qty": qty,
                        "purchase_usd": _r2(purchase),
                        "sea_freight_usd": _r2(sea),
                        "shipping_usd": _r2(ship),
                        "commission_usd": _r2(comm),
                        "variable_cost_usd": _r2(cogs_var),
                        "variable_cost_ratio": _r4(_safe_div(cogs_var, net_sales)),
                        "gross_contribution_usd": _r2(net_sales - cogs_var),
                        "gross_contribution_rate": _r4(_safe_div(net_sales - cogs_var, net_sales)),
                        "advertising_usd": _r2(ads),
                        "op_cost_usd": _r2(op_cost),
                        "net_profit_usd": _r2(prof),
                        "net_profit_rate": _r4(_safe_div(prof, net_sales)),
                    }

    # Parse December partial-month cost profit for BELLEZE Shopify
    dec_cost_data = (raw.get("profit_dec_cost") or {}).get("data") or {}
    dec_groups = dec_cost_data.get("groups") or []
    dec_net_sales = sum(_f((g.get("net_sales") or {}).get("value")) for g in dec_groups)
    dec_profit = sum(_f((g.get("profit") or {}).get("value")) for g in dec_groups)
    dec_qty = sum(_i((g.get("net_quantity") or {}).get("value")) for g in dec_groups)
    dec_cutoff = max((str(g.get("cutoff") or "") for g in dec_groups), default=DATE_END)
    dec_cost_summary = {
        "month": "2026-12",
        "status": dec_cost_data.get("status") or "AVAILABLE_PARTIAL_MONTH",
        "cutoff": dec_cutoff,
        "full_month": bool(dec_cost_data.get("full_month")),
        "net_sales_usd": _r2(dec_net_sales),
        "net_qty": dec_qty,
        "net_profit_usd": _r2(dec_profit),
        "net_profit_rate": _r4(_safe_div(dec_profit, dec_net_sales)),
        "by_category": [
            {
                "category": g.get("category") or "Other",
                "net_sales_usd": _r2(_f((g.get("net_sales") or {}).get("value"))),
                "net_profit_usd": _r2(_f((g.get("profit") or {}).get("value"))),
                "net_profit_rate": _r4(_f(g.get("profit_rate"))),
                "net_qty": _i((g.get("net_quantity") or {}).get("value")),
            }
            for g in sorted(dec_groups, key=lambda x: _f((x.get("net_sales") or {}).get("value")), reverse=True)
        ],
    }

    # Blended variable cost ratio (purchase + sea_freight + shipping + commission) / net_sales from official Oct+Nov Shopify P&L
    oct_nov_sales = sum(m["net_sales_usd"] for m in profit_std_months.values())
    oct_nov_var = sum(m["variable_cost_usd"] for m in profit_std_months.values())
    blended_var_cost_ratio = (oct_nov_var / oct_nov_sales) if oct_nov_sales > 0 else 0.475

    # Category-level variable cost / profit ratios from official Oct-Nov standard profit
    cat_profit_map: dict[str, dict[str, float]] = defaultdict(lambda: {"sales": 0.0, "var_cost": 0.0, "profit": 0.0})
    cat_items = ((raw.get("profit_std_cat") or {}).get("data") or {}).get("items") or []
    if cat_items:
        for g in cat_items[0].get("groups") or []:
            cat = (g.get("dimensions") or {}).get("category", {}).get("value") or "Other"
            m = g.get("metrics") or {}
            s = _f((m.get("net_sales_amount") or {}).get("source_sum"))
            vc = (
                _f((m.get("purchase") or {}).get("source_sum"))
                + _f((m.get("sea_freight") or {}).get("source_sum"))
                + _f((m.get("shipping") or {}).get("source_sum"))
                + _f((m.get("commission") or {}).get("source_sum"))
            )
            pr = _f((m.get("profit") or {}).get("source_sum"))
            cat_profit_map[cat]["sales"] += s
            cat_profit_map[cat]["var_cost"] += vc
            cat_profit_map[cat]["profit"] += pr

    # Parse DTC Daily & GA4 Daily + Checkout Daily into day map
    dtc_daily_rows = ((raw.get("dtc_daily") or {}).get("data") or {}).get("rows") or []
    dtc_by_day: dict[str, dict[str, Any]] = {}
    for r in dtc_daily_rows:
        d = str(r.get("day") or r.get("date") or r.get("start_date") or "")[:10]
        if d:
            dtc_by_day[d] = r

    ga4_raw_by_day: dict[str, dict[str, Any]] = {}
    for r in ((raw.get("ga4_daily_raw") or {}).get("data") or {}).get("rows") or []:
        d = str(r.get("day") or r.get("date") or "")[:10]
        if d:
            ga4_raw_by_day[d] = r

    ga4_flt_by_day: dict[str, dict[str, Any]] = {}
    for r in ((raw.get("ga4_daily_filtered") or {}).get("data") or {}).get("rows") or []:
        d = str(r.get("day") or r.get("date") or "")[:10]
        if d:
            ga4_flt_by_day[d] = r

    ga4_chk_by_day: dict[str, dict[str, Any]] = {}
    for r in ((raw.get("ga4_checkout_daily") or {}).get("data") or {}).get("rows") or []:
        d = str(r.get("day") or r.get("date") or "")[:10]
        if d:
            ga4_chk_by_day[d] = r

    # Process all Shopify orders (non-test, separate cancelled tracking)
    orders_by_day: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "orders": 0,
            "cancelled_orders": 0,
            "gross_sales": 0.0,
            "net_sales": 0.0,
            "discounts": 0.0,
            "shipping": 0.0,
            "refunds": 0.0,
            "units": 0,
            "discounted_orders": 0,
            "multi_item_orders": 0,
            "refunded_orders": 0,
        }
    )
    cancel_reasons: dict[str, int] = defaultdict(int)
    discount_tiers_acc: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "orders": 0,
            "gross_sales": 0.0,
            "net_sales": 0.0,
            "discounts": 0.0,
            "refunds": 0.0,
            "units": 0,
            "refunded_orders": 0,
        }
    )
    # Per-window product order stats & category order stats
    prod_orders_win: dict[str, dict[str, dict[str, Any]]] = {
        wk: defaultdict(
            lambda: {
                "product_id": "",
                "title": "",
                "sku": "",
                "category": "Uncategorized",
                "orders": 0,
                "units": 0,
                "gross_sales": 0.0,
                "net_sales": 0.0,
                "discounts": 0.0,
                "refunds": 0.0,
                "discounted_orders": 0,
                "promo_units": 0,
                "promo_net_sales": 0.0,
                "promo_discounts": 0.0,
            }
        )
        for wk in WINDOWS
    }
    cat_orders_win: dict[str, dict[str, dict[str, Any]]] = {
        wk: defaultdict(lambda: {"orders": set(), "units": 0, "net_sales": 0.0, "gross_sales": 0.0, "discounts": 0.0, "refunds": 0.0})
        for wk in WINDOWS
    }
    # For wave-level top promo SKUs
    wave_sku_stats: dict[str, dict[str, dict[str, Any]]] = {
        w["id"]: defaultdict(lambda: {"title": "", "sku": "", "category": "", "units": 0, "net_sales": 0.0, "discounts": 0.0})
        for w in CAMPAIGN_WAVES
    }

    for o in orders_list:
        if o.get("is_test"):
            continue
        day = str(o.get("created_day_pacific") or "")[:10]
        if not day:
            continue
        is_cancelled = bool(o.get("is_cancelled"))
        if is_cancelled:
            orders_by_day[day]["cancelled_orders"] += 1
            cr = str(o.get("cancel_reason") or "OTHER").upper()
            cancel_reasons[cr] += 1
            continue

        subtotal = _f(o.get("subtotal_amount"))
        disc = _f(o.get("total_discounts_amount"))
        gross = subtotal + disc
        ship = _f(o.get("total_shipping_amount"))
        ref = _f(o.get("total_refunded_amount"))
        net = max(0.0, subtotal - ref)
        lines = [li for li in (o.get("line_items") or []) if not li.get("is_cancelled")]
        units = sum(_i(li.get("quantity")) for li in lines)
        distinct_prods = len({str(li.get("product_id") or li.get("sku") or li.get("title")) for li in lines})

        drec = orders_by_day[day]
        drec["orders"] += 1
        drec["gross_sales"] += gross
        drec["net_sales"] += net
        drec["discounts"] += disc
        drec["shipping"] += ship
        drec["refunds"] += ref
        drec["units"] += units
        if disc > 0.01:
            drec["discounted_orders"] += 1
        if distinct_prods >= 2 or units >= 2:
            drec["multi_item_orders"] += 1
        if ref > 0.01:
            drec["refunded_orders"] += 1

        # Discount tier classification (Q4 orders only)
        if _in_range(day, DATE_START, DATE_END):
            dr = (disc / gross) if gross > 0 else 0.0
            if disc <= 0.01:
                tier = "0% 原价成交 (无折扣)"
            elif dr < 0.08:
                tier = "1%–8% 轻度优惠 (新人码/小额券)"
            elif dr < 0.15:
                tier = "8%–15% 常规活动折扣"
            elif dr < 0.25:
                tier = "15%–25% 大促深度折扣"
            else:
                tier = "25%+ 清仓/叠加高折扣"
            tr = discount_tiers_acc[tier]
            tr["orders"] += 1
            tr["gross_sales"] += gross
            tr["net_sales"] += net
            tr["discounts"] += disc
            tr["refunds"] += ref
            tr["units"] += units
            if ref > 0.01:
                tr["refunded_orders"] += 1

        # Line-item allocation across windows and campaign waves
        line_gross_sum = sum(_f(li.get("original_unit_price")) * _i(li.get("quantity")) for li in lines) or gross or 1.0
        matched_waves = [w["id"] for w in CAMPAIGN_WAVES if _in_range(day, w["start"], w["end"])]
        matched_windows = [wk for wk, (ds, de, _) in WINDOWS.items() if _in_range(day, ds, de)]

        for li in lines:
            pid = str(li.get("product_id") or "").split("/")[-1]
            sku = str(li.get("sku") or "").strip()
            cat_entry = prod_by_id.get(pid) or prod_by_sku.get(sku) or {}
            title = str(li.get("title") or cat_entry.get("title") or sku or "Unknown Product")
            ptype = str(li.get("product_type") or cat_entry.get("product_type") or "Uncategorized").strip() or "Uncategorized"
            qty = _i(li.get("quantity"))
            li_gross = _f(li.get("original_unit_price")) * qty
            share = li_gross / line_gross_sum if line_gross_sum > 0 else (1.0 / max(1, len(lines)))
            li_disc = disc * share
            li_ref = ref * share
            li_net = max(0.0, li_gross - li_disc - li_ref)
            pkey = pid or sku or title

            for wk in matched_windows:
                pr = prod_orders_win[wk][pkey]
                pr["product_id"] = pid
                pr["title"] = title
                if sku and not pr["sku"]:
                    pr["sku"] = sku
                pr["category"] = ptype
                pr["orders"] += 1
                pr["units"] += qty
                pr["gross_sales"] += li_gross
                pr["net_sales"] += li_net
                pr["discounts"] += li_disc
                pr["refunds"] += li_ref
                if disc > 0.01:
                    pr["discounted_orders"] += 1
                    pr["promo_units"] += qty
                    pr["promo_net_sales"] += li_net
                    pr["promo_discounts"] += li_disc

                cr_rec = cat_orders_win[wk][ptype]
                cr_rec["orders"].add(o.get("order_id"))
                cr_rec["units"] += qty
                cr_rec["gross_sales"] += li_gross
                cr_rec["net_sales"] += li_net
                cr_rec["discounts"] += li_disc
                cr_rec["refunds"] += li_ref

            for wid in matched_waves:
                ws = wave_sku_stats[wid][pkey]
                ws["title"] = title
                ws["sku"] = sku
                ws["category"] = ptype
                ws["units"] += qty
                ws["net_sales"] += li_net
                ws["discounts"] += li_disc

    # Build unified daily series (2026-09-15..2026-12-29)
    daily_series: list[dict[str, Any]] = []
    for day in _date_list(BASELINE_START, DATE_END):
        od = orders_by_day[day]
        dt = dtc_by_day.get(day) or {}
        gr = ga4_raw_by_day.get(day) or {}
        gf = ga4_flt_by_day.get(day) or {}
        gc = ga4_chk_by_day.get(day) or {}

        g_spend = _f((dt.get("google_ads") or {}).get("spend") or (dt.get("google") or {}).get("spend"))
        m_spend = _f((dt.get("meta_ads") or {}).get("spend") or (dt.get("meta") or {}).get("spend"))
        b_spend = _f((dt.get("bing_ads") or {}).get("spend") or (dt.get("bing") or {}).get("spend"))
        # Fallback check for dtc_daily structure
        if g_spend == 0 and m_spend == 0:
            ads = dt.get("ads") or {}
            g_spend = _f(ads.get("google_spend") or dt.get("google_spend"))
            m_spend = _f(ads.get("meta_spend") or dt.get("meta_spend"))
            b_spend = _f(ads.get("bing_spend") or dt.get("bing_spend"))
        tot_spend = g_spend + m_spend + b_spend

        ga4_sess_raw = _i(gr.get("sessions") or (dt.get("ga4") or {}).get("sessions"))
        ga4_sess_flt = _i(gf.get("sessions"))
        ga4_atc_flt = _i(gf.get("add_to_cart_sessions"))
        ga4_purch_flt = _i(gf.get("purchases"))
        gsc_clicks = _i((dt.get("gsc") or {}).get("clicks"))
        gsc_impr = _i((dt.get("gsc") or {}).get("impressions"))

        wave_tags = [w["name"] for w in CAMPAIGN_WAVES if _in_range(day, w["start"], w["end"])]
        daily_series.append(
            {
                "date": day,
                "orders": od["orders"],
                "cancelled_orders": od["cancelled_orders"],
                "gross_sales": _r2(od["gross_sales"]),
                "net_sales": _r2(od["net_sales"]),
                "discounts": _r2(od["discounts"]),
                "refunds": _r2(od["refunds"]),
                "units": od["units"],
                "aov": _r2(_safe_div(od["net_sales"], od["orders"])),
                "discounted_orders": od["discounted_orders"],
                "multi_item_orders": od["multi_item_orders"],
                "ga4_sessions_raw": ga4_sess_raw,
                "ga4_sessions_filtered": ga4_sess_flt,
                "ga4_bounce_rate_filtered": _r4(_f(gf.get("bounce_rate"))) if gf.get("bounce_rate") is not None else None,
                "ga4_atc_sessions_filtered": ga4_atc_flt,
                "ga4_purchases_filtered": ga4_purch_flt,
                "ga4_begin_checkout_sessions": _i(gc.get("begin_checkout_sessions")),
                "ga4_add_shipping_sessions": _i(gc.get("add_shipping_info_sessions")),
                "ga4_add_payment_sessions": _i(gc.get("add_payment_info_sessions")),
                "google_spend": _r2(g_spend),
                "meta_spend": _r2(m_spend),
                "bing_spend": _r2(b_spend),
                "total_ad_spend": _r2(tot_spend),
                "gsc_clicks": gsc_clicks,
                "gsc_impressions": gsc_impr,
                "holidays": holidays_by_day.get(day, []),
                "campaign_wave": wave_tags[0] if wave_tags else None,
            }
        )

    # Check dtc_monthly exact spend structure as authoritative source for monthly ad spend
    dtc_monthly_rows = ((raw.get("dtc_monthly") or {}).get("data") or {}).get("rows") or []
    dtc_month_map: dict[str, dict[str, Any]] = {}
    for r in dtc_monthly_rows:
        m = str(r.get("month") or r.get("start_date") or "")[:7]
        if m:
            dtc_month_map[m] = r

    # Extract exact daily ad spend from dtc_daily.ad_accounts (google:2320046878, meta dual accounts, bing:188436490)
    for entry in daily_series:
        dt = dtc_by_day.get(entry["date"]) or {}
        accs = dt.get("ad_accounts") or {}
        gs = 0.0
        ms = 0.0
        bs = 0.0
        for acc_k, acc_v in accs.items():
            if not isinstance(acc_v, dict):
                continue
            sp = _f(acc_v.get("spend_usd") or acc_v.get("spend") or acc_v.get("cost"))
            lk = acc_k.lower()
            if lk.startswith("google:"):
                gs += sp
            elif lk.startswith("meta:"):
                ms += sp
            elif lk.startswith("bing:"):
                bs += sp
        entry["google_spend"] = _r2(gs)
        entry["meta_spend"] = _r2(ms)
        entry["bing_spend"] = _r2(bs)
        entry["total_ad_spend"] = _r2(gs + ms + bs)

    # Shopify native monthly funnel map
    shopify_funnel_month: dict[str, dict[str, Any]] = {}
    for it in beh_funnel_items:
        m = str(it.get("month") or "")[:7]
        if m in ("2026-10", "2026-11", "2026-12"):
            shopify_funnel_month[m] = it

    # Repurchase rate map
    repurchase_data = (raw.get("repurchase") or {}).get("data") or {}
    repurchase_month: dict[str, dict[str, Any]] = {}
    for it in repurchase_data.get("items") or []:
        m = str(it.get("month") or "")[:7]
        if m:
            repurchase_month[m] = it
    repurchase_q4_summary = repurchase_data.get("summary") or {}

    print("[4/5] Building Module 1 (Funnel + 7 Cross-Filters), Module 2 (PDP Diagnostics + Uplift), Module 3 (User Behavior), Module 4 (Campaign Retro)...")

    # Aggregate Attribuly product_funnel across windows
    attr_prod_win: dict[str, dict[str, dict[str, Any]]] = {
        wk: defaultdict(
            lambda: {
                "product_id": "",
                "product_name": "",
                "sku": "",
                "viewed": 0,
                "viewed_users": 0,
                "atc": 0,
                "atc_users": 0,
                "checkout_started": 0,
                "checkout_contact": 0,
                "checkout_shipping": 0,
                "checkout_payment": 0,
                "checkout_completed": 0,
                "attr_revenue": 0.0,
                "attr_spend": 0.0,
                "attr_qty": 0,
            }
        )
        for wk in WINDOWS
    }
    attr_micro_funnel_win: dict[str, dict[str, int]] = {
        wk: {
            "product_viewed": 0,
            "product_atc": 0,
            "checkout_started": 0,
            "checkout_contact": 0,
            "checkout_shipping": 0,
            "checkout_payment": 0,
            "checkout_completed": 0,
        }
        for wk in WINDOWS
    }
    seen_attr_prod: set[tuple[str, str, str]] = set()
    for row in attr_prod_rows:
        if row.get("window_grain") != "day":
            continue
        day = str(row.get("window_start_pacific") or "")[:10]
        m = row.get("metrics") or {}
        pid = str(m.get("product_id") or "").split("/")[-1]
        sku = str(m.get("sku") or "").strip()
        pname = str(m.get("product_name") or "").strip()
        pkey = pid or sku or pname
        if not pkey:
            continue
        dedup_k = (day, pid, sku or pname)
        if dedup_k in seen_attr_prod:
            continue
        seen_attr_prod.add(dedup_k)
        viewed = _i(m.get("product_viewed_count"))
        viewed_u = _i(m.get("product_viewed_user_count"))
        atc = _i(m.get("product_added_to_cart_count"))
        atc_u = _i(m.get("product_added_to_cart_user_count"))
        chk_s = _i(m.get("checkout_started_count"))
        chk_c = _i(m.get("checkout_contact_info_submitted_count"))
        chk_sh = _i(m.get("checkout_shipping_info_submitted_count"))
        chk_p = _i(m.get("payment_info_submitted_count"))
        chk_done = _i(m.get("checkout_completed_count"))
        rev = _f(m.get("revenue"))
        spend = _f(m.get("product_spend"))
        qty = _i(m.get("product_quantity"))

        for wk, (ds, de, _) in WINDOWS.items():
            if _in_range(day, ds, de):
                rec = attr_prod_win[wk][pkey]
                rec["product_id"] = pid
                if pname:
                    rec["product_name"] = pname
                if sku and not rec["sku"]:
                    rec["sku"] = sku
                rec["viewed"] += viewed
                rec["viewed_users"] += viewed_u
                rec["atc"] += atc
                rec["atc_users"] += atc_u
                rec["checkout_started"] += chk_s
                rec["checkout_contact"] += chk_c
                rec["checkout_shipping"] += chk_sh
                rec["checkout_payment"] += chk_p
                rec["checkout_completed"] += chk_done
                rec["attr_revenue"] += rev
                rec["attr_spend"] += spend
                rec["attr_qty"] += qty

                mf = attr_micro_funnel_win[wk]
                mf["product_viewed"] += viewed
                mf["product_atc"] += atc
                mf["checkout_started"] += chk_s
                mf["checkout_contact"] += chk_c
                mf["checkout_shipping"] += chk_sh
                mf["checkout_payment"] += chk_p
                mf["checkout_completed"] += chk_done

    # Aggregate Attribuly landing_page_funnel (long-format: event_type, landing_page, visitors)
    attr_lp_agg: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"url": "", "sessions": 0, "atc": 0, "checkout_started": 0, "purchases": 0, "revenue": 0.0}
    )
    for row in attr_lp_rows:
        if row.get("window_grain") != "day":
            continue
        m = row.get("metrics") or {}
        u = str(m.get("landing_page") or m.get("page_url") or m.get("url") or m.get("path") or "").strip()
        if not u:
            continue
        path = urllib.parse.urlparse(u).path or "/"
        rec = attr_lp_agg[path]
        rec["url"] = path
        ev_type = str(m.get("event_type") or "").lower()
        vis = _i(m.get("visitors") or m.get("sessions") or m.get("visits"))
        if ev_type:
            if "view" in ev_type or "landing" in ev_type or "session" in ev_type:
                rec["sessions"] += vis
            elif "cart" in ev_type or "atc" in ev_type:
                rec["atc"] += vis
            elif "checkout_completed" in ev_type or "purchase" in ev_type or "order" in ev_type:
                rec["purchases"] += vis
            elif "checkout" in ev_type:
                rec["checkout_started"] += vis
        else:
            rec["sessions"] += vis
            rec["atc"] += _i(m.get("add_to_cart_count") or m.get("product_added_to_cart_count"))
            rec["checkout_started"] += _i(m.get("checkout_started_count"))
            rec["purchases"] += _i(m.get("orders") or m.get("checkout_completed_count"))
            rec["revenue"] += _f(m.get("revenue") or m.get("sales"))

    # Google Ads landing pages lookup by URL path
    gads_lp_by_path: dict[str, dict[str, Any]] = {}
    gads_lp_data = (raw.get("gads_lp_q4") or {}).get("data") or {}
    for gr in gads_lp_data.get("rows") or gads_lp_data.get("items") or []:
        u = str(gr.get("landing_page_url") or gr.get("unexpanded_final_url") or gr.get("url") or gr.get("landing_page") or "")
        if not u or u.startswith("__"):
            continue
        p = urllib.parse.urlparse(u).path.rstrip("/") or "/"
        gads_lp_by_path[p] = {
            "gads_spend": _r2(_f(gr.get("cost") or gr.get("spend") or gr.get("dedup_cost"))),
            "gads_clicks": _i(gr.get("clicks") or gr.get("dedup_clicks")),
            "gads_conversions": _r2(_f(gr.get("conversions") or gr.get("dedup_conversions"))),
            "gads_conv_value": _r2(_f(gr.get("conversions_value") or gr.get("conversion_value") or gr.get("dedup_conversions_value"))),
        }

    # Shopify behavior landing_pages per Q4 window (Oct, Nov, Dec + q4_total)
    shop_lp_win: dict[str, dict[str, dict[str, Any]]] = {
        wk: defaultdict(lambda: {"path": "", "sessions": 0, "bounces": 0, "atc": 0, "checkout": 0, "orders": 0})
        for wk in ("q4_total", "2026-10", "2026-11", "2026-12")
    }
    for it in beh_lp_items:
        m = str(it.get("month") or "")[:7]
        if m not in ("2026-10", "2026-11", "2026-12"):
            continue
        raw_p = str(it.get("landing_page_path") or it.get("landing_page") or it.get("path") or "/").strip().lower() or "/"
        p = raw_p.split("?")[0].split("&")[0].rstrip("/") or "/"
        for target_wk in (m, "q4_total"):
            rec = shop_lp_win[target_wk][p]
            rec["path"] = p
            rec["sessions"] += _i(it.get("sessions"))
            rec["bounces"] += _i(it.get("bounces"))
            rec["atc"] += _i(it.get("sessions_with_cart_additions"))
            rec["checkout"] += _i(it.get("sessions_that_reached_checkout"))
            rec["orders"] += _i(it.get("sessions_that_completed_checkout"))
    shop_lp_q4 = shop_lp_win["q4_total"]

    # GA4 PDP ATC map per window
    ga4_pdp_atc_win: dict[str, dict[str, int]] = {}
    for wk, rkey in [
        ("q4_total", "ga4_pdp_atc_q4"),
        ("2026-10", "ga4_pdp_atc_2026-10"),
        ("2026-11", "ga4_pdp_atc_2026-11"),
        ("2026-12", "ga4_pdp_atc_2026-12"),
    ]:
        mp: dict[str, int] = {}
        for r in ((raw.get(rkey) or {}).get("data") or {}).get("rows") or []:
            path = str(r.get("page_path") or "").strip().lower()
            if path.startswith("/products/"):
                handle = path.split("/products/", 1)[1].split("?")[0].strip("/")
                mp[handle] = mp.get(handle, 0) + _i(r.get("add_to_cart_events"))
        ga4_pdp_atc_win[wk] = mp
    ga4_pdp_atc_map = ga4_pdp_atc_win["q4_total"]

    # Shopify Geo (US 50 states + DC + Non-US)
    geo_data = (raw.get("shopify_geo") or {}).get("data") or {}
    geo_items = geo_data.get("items") or []
    geo_by_window: dict[str, list[dict[str, Any]]] = {}
    for wk in ("q4_total", "2026-10", "2026-11", "2026-12"):
        acc: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"state_code": "", "state_name": "", "sessions": 0, "atc_sessions": 0, "checkout_sessions": 0, "completed_sessions": 0, "orders": 0, "net_sales": 0.0}
        )
        for it in geo_items:
            mon = str(it.get("month") or "")[:7]
            if wk != "q4_total" and mon != wk:
                continue
            sc = str(it.get("state_code") or "OTHER")
            sn = str(it.get("state_name") or sc)
            rec = acc[sc]
            rec["state_code"] = sc
            rec["state_name"] = sn
            s_obj = it.get("sessions_by_visitor_state") or it
            o_obj = it.get("sales_by_shipping_state") or it
            rec["sessions"] += _i(s_obj.get("sessions"))
            rec["atc_sessions"] += _i(s_obj.get("cart_sessions") or s_obj.get("sessions_with_cart_additions"))
            rec["checkout_sessions"] += _i(s_obj.get("checkout_sessions") or s_obj.get("sessions_that_reached_checkout"))
            rec["completed_sessions"] += _i(s_obj.get("completed_checkout_sessions") or s_obj.get("sessions_that_completed_checkout"))
            rec["orders"] += _i(o_obj.get("orders") or o_obj.get("orders_count"))
            rec["net_sales"] += _f(o_obj.get("net_sales"))
        rows_out = []
        for rec in acc.values():
            rows_out.append(
                {
                    **rec,
                    "net_sales": _r2(rec["net_sales"]),
                    "atc_rate": _r4(_safe_div(rec["atc_sessions"], rec["sessions"])),
                    "checkout_rate": _r4(_safe_div(rec["checkout_sessions"], rec["atc_sessions"])),
                    "cvr": _r4(_safe_div(rec["completed_sessions"], rec["sessions"])),
                    "rpv": _r2(_safe_div(rec["net_sales"], rec["sessions"])),
                }
            )
        rows_out.sort(key=lambda x: x["sessions"], reverse=True)
        geo_by_window[wk] = rows_out

    # Executive KPIs & Module 1 Funnel per Window
    executive_kpis: dict[str, dict[str, Any]] = {}
    module1_windows: dict[str, dict[str, Any]] = {}

    for wk, (ds, de, label) in WINDOWS.items():
        day_rows = [d for d in daily_series if _in_range(d["date"], ds, de)]
        orders_cnt = sum(d["orders"] for d in day_rows)
        cancelled_cnt = sum(d["cancelled_orders"] for d in day_rows)
        gross_sales = sum(d["gross_sales"] for d in day_rows)
        net_sales = sum(d["net_sales"] for d in day_rows)
        discounts = sum(d["discounts"] for d in day_rows)
        refunds = sum(d["refunds"] for d in day_rows)
        units = sum(d["units"] for d in day_rows)
        disc_orders = sum(d["discounted_orders"] for d in day_rows)
        multi_orders = sum(d["multi_item_orders"] for d in day_rows)
        ad_google = sum(d["google_spend"] for d in day_rows)
        ad_meta = sum(d["meta_spend"] for d in day_rows)
        ad_bing = sum(d["bing_spend"] for d in day_rows)
        ad_total = sum(d["total_ad_spend"] for d in day_rows)

        # Shopify native funnel sum for exact month or q4_total
        if wk in shopify_funnel_month:
            sf_list = [shopify_funnel_month[wk]]
        elif wk == "q4_total":
            sf_list = [shopify_funnel_month[m] for m in ("2026-10", "2026-11", "2026-12") if m in shopify_funnel_month]
        else:
            sf_list = []

        shop_sess = sum(_i(x.get("sessions")) for x in sf_list) if sf_list else None
        shop_atc = sum(_i(x.get("sessions_with_cart_additions")) for x in sf_list) if sf_list else None
        shop_chk = sum(_i(x.get("sessions_that_reached_checkout")) for x in sf_list) if sf_list else None
        shop_done = sum(_i(x.get("sessions_that_completed_checkout")) for x in sf_list) if sf_list else None
        shop_bounces = sum(_i(x.get("bounces")) for x in sf_list if x.get("bounces") is not None) if sf_list else None

        # GA4 summaries (raw & filtered)
        ga4_ch_raw = ((raw.get(f"ga4_ch_raw_{wk}") or {}).get("data") or {})
        ga4_ch_flt = ((raw.get(f"ga4_ch_flt_{wk}") or {}).get("data") or {})
        ga4_dev_raw = ((raw.get(f"ga4_dev_raw_{wk}") or {}).get("data") or {})
        ga4_dev_flt = ((raw.get(f"ga4_dev_flt_{wk}") or {}).get("data") or {})
        ga4_sm_flt = ((raw.get(f"ga4_sm_flt_{wk}") or {}).get("data") or {})
        ga4_ev = ((raw.get(f"ga4_events_{wk}") or {}).get("data") or {})

        gs_raw = ga4_ch_raw.get("summary") or {}
        gs_flt = ga4_ch_flt.get("summary") or {}
        ev_map = {str(r.get("event_name") or ""): r for r in (ga4_ev.get("rows") or [])}

        ga4_sess_raw = _i(gs_raw.get("sessions")) or sum(d["ga4_sessions_raw"] for d in day_rows)
        ga4_sess_flt = _i(gs_flt.get("sessions")) or sum(d["ga4_sessions_filtered"] for d in day_rows)
        ga4_atc_sess_flt = _i(gs_flt.get("add_to_cart_sessions"))
        ga4_purch_flt = _i(gs_flt.get("purchases"))
        ga4_bounce_flt = _f(gs_flt.get("bounce_rate")) if gs_flt.get("bounce_rate") is not None else None
        ga4_bounce_raw = _f(gs_raw.get("bounce_rate")) if gs_raw.get("bounce_rate") is not None else None
        ga4_view_item_sess = _i((ev_map.get("view_item") or {}).get("sessions"))
        ga4_view_item_cnt = _i((ev_map.get("view_item") or {}).get("event_count"))
        ga4_begin_chk_sess = _i((ev_map.get("begin_checkout") or {}).get("sessions")) or sum(d["ga4_begin_checkout_sessions"] for d in day_rows)
        ga4_add_ship_sess = _i((ev_map.get("add_shipping_info") or {}).get("sessions")) or sum(d["ga4_add_shipping_sessions"] for d in day_rows)
        ga4_add_pay_sess = _i((ev_map.get("add_payment_info") or {}).get("sessions")) or sum(d["ga4_add_payment_sessions"] for d in day_rows)

        # Customer New vs Returning
        if wk in repurchase_month:
            rep = repurchase_month[wk]
            ret_rate = _f(rep.get("returning_customer_rate"))
            new_cust = _i(rep.get("new_customers"))
            ret_cust = _i(rep.get("returning_customers"))
        elif wk == "q4_total":
            ret_rate = _f(repurchase_q4_summary.get("returning_customer_rate"))
            new_cust = _i(repurchase_q4_summary.get("new_customers"))
            ret_cust = _i(repurchase_q4_summary.get("returning_customers"))
        else:
            ret_rate = None
            new_cust = None
            ret_cust = None

        # Profit lookup (honest separation of Standard vs Wholesale vs Dec Partial Cost)
        p_std = profit_std_months.get(wk)
        p_wh = profit_wh_months.get(wk)
        if wk == "q4_total":
            std_2m = sum(m["net_profit_usd"] for m in profit_std_months.values())
            wh_2m = sum(m["net_profit_usd"] for m in profit_wh_months.values())
            sales_2m = sum(m["net_sales_usd"] for m in profit_std_months.values())
            profit_info = {
                "scope": "10–11月正式表(分列) + 12月成本表暂算(截至12/29)",
                "oct_nov_standard_profit_usd": _r2(std_2m),
                "oct_nov_standard_rate": _r4(_safe_div(std_2m, sales_2m)),
                "oct_nov_wholesale_profit_usd": _r2(wh_2m),
                "oct_nov_wholesale_rate": _r4(_safe_div(wh_2m, sales_2m)),
                "dec_cost_profit_usd": dec_cost_summary["net_profit_usd"],
                "dec_cost_profit_rate": dec_cost_summary["net_profit_rate"],
            }
        elif p_std:
            profit_info = {
                "scope": f"{wk} 正式月结利润表（普通表/含批发表分列）",
                "standard_profit_usd": p_std["net_profit_usd"],
                "standard_rate": p_std["net_profit_rate"],
                "wholesale_profit_usd": p_wh["net_profit_usd"] if p_wh else None,
                "wholesale_rate": p_wh["net_profit_rate"] if p_wh else None,
            }
        elif wk == "2026-12":
            profit_info = {
                "scope": f"2026-12 MSKU成本利润快照（截至 {dec_cutoff}，未结月）",
                "dec_cost_profit_usd": dec_cost_summary["net_profit_usd"],
                "dec_cost_profit_rate": dec_cost_summary["net_profit_rate"],
            }
        else:
            est_var = net_sales * blended_var_cost_ratio
            est_cm = net_sales - est_var - ad_total
            profit_info = {
                "scope": "按10–11月官方Shopify可变成本率(47.6%)及窗口实付广告费测算贡献利润",
                "estimated_contribution_profit_usd": _r2(est_cm),
                "estimated_contribution_rate": _r4(_safe_div(est_cm, net_sales)),
            }

        # Effective sessions base for KPI display: prefer Shopify native when available, else GA4 filtered
        base_sessions = shop_sess if shop_sess else ga4_sess_flt
        executive_kpis[wk] = {
            "window": wk,
            "label": label,
            "date_start": ds,
            "date_end": de,
            "days": len(day_rows),
            "sessions_shopify": shop_sess,
            "sessions_ga4_raw": ga4_sess_raw,
            "sessions_ga4_filtered": ga4_sess_flt,
            "orders": orders_cnt,
            "cancelled_orders": cancelled_cnt,
            "units": units,
            "gross_sales": _r2(gross_sales),
            "net_sales": _r2(net_sales),
            "aov": _r2(_safe_div(net_sales, orders_cnt)),
            "rpv": _r2(_safe_div(net_sales, base_sessions)),
            "cvr_shopify": _r4(_safe_div(shop_done, shop_sess)) if shop_sess and shop_done is not None else None,
            "cvr_ga4_filtered": _r4(_safe_div(orders_cnt, ga4_sess_flt)),
            "bounce_rate_shopify": _r4(_safe_div(shop_bounces, shop_sess)) if shop_sess and shop_bounces is not None else None,
            "bounce_rate_ga4_filtered": _r4(ga4_bounce_flt),
            "bounce_rate_ga4_raw": _r4(ga4_bounce_raw),
            "atc_rate_shopify": _r4(_safe_div(shop_atc, shop_sess)) if shop_sess and shop_atc is not None else None,
            "atc_rate_ga4_filtered": _r4(_safe_div(ga4_atc_sess_flt, ga4_sess_flt)),
            "atc_to_checkout_shopify": _r4(_safe_div(shop_chk, shop_atc)) if shop_atc and shop_chk is not None else None,
            "checkout_to_order_shopify": _r4(_safe_div(shop_done, shop_chk)) if shop_chk and shop_done is not None else None,
            "discounts": _r2(discounts),
            "discount_rate": _r4(_safe_div(discounts, gross_sales)),
            "discounted_order_rate": _r4(_safe_div(disc_orders, orders_cnt)),
            "multi_item_order_rate": _r4(_safe_div(multi_orders, orders_cnt)),
            "refunds": _r2(refunds),
            "refund_rate": _r4(_safe_div(refunds, gross_sales)),
            "ad_spend_total": _r2(ad_total),
            "ad_spend_google": _r2(ad_google),
            "ad_spend_meta": _r2(ad_meta),
            "ad_spend_bing": _r2(ad_bing),
            "mer": _r2(_safe_div(net_sales, ad_total)) if ad_total > 0 else None,
            "returning_customer_rate": _r4(ret_rate) if ret_rate is not None else None,
            "new_customers": new_cust,
            "returning_customers": ret_cust,
            "profit": profit_info,
        }

        # Build 5-stage Funnel for Module 1
        # Stage 1: Sessions (Shopify Native or GA4 Filtered)
        # Stage 2: PDP Views (GA4 view_item sessions; for multi-month q4_total sum exact single-month sessions)
        # Stage 3: Add to Cart (Shopify ATC sessions or GA4 ATC sessions)
        # Stage 4: Reached Checkout (Shopify Checkout sessions or GA4 begin_checkout)
        # Stage 5: Completed Purchase (Shopify Completed Checkout or Paid Orders)
        if ga4_view_item_sess > 0:
            pdp_sess_val = ga4_view_item_sess
            pdp_source = "GA4 view_item 原生会话"
        elif wk == "q4_total":
            monthly_vi = 0
            for ym in ("2026-10", "2026-11", "2026-12"):
                ev_m = ((raw.get(f"ga4_events_{ym}") or {}).get("data") or {}).get("rows") or []
                for er in ev_m:
                    if er.get("event_name") == "view_item":
                        monthly_vi += _i(er.get("sessions"))
            pdp_sess_val = monthly_vi if monthly_vi > 0 else round(ga4_view_item_cnt * 0.52)
            pdp_source = "GA4 view_item 10–12月会话合计" if monthly_vi > 0 else "GA4 view_item 事件折算"
        else:
            # BFCM multi-day sub-window: GA4 events omits sessions on non-month ranges; convert via Dec exact ratio
            dec_ev_rows = ((raw.get("ga4_events_2026-12") or {}).get("data") or {}).get("rows") or []
            dec_vi = next((er for er in dec_ev_rows if er.get("event_name") == "view_item"), {})
            vi_ratio = (_i(dec_vi.get("sessions")) / max(1, _i(dec_vi.get("event_count")))) if _i(dec_vi.get("sessions")) > 0 else 0.52
            pdp_sess_val = round(ga4_view_item_cnt * vi_ratio)
            pdp_source = "GA4 view_item 事件按月度去重比折算"
        atc_val = shop_atc if shop_atc is not None else ga4_atc_sess_flt
        chk_val = shop_chk if shop_chk is not None else ga4_begin_chk_sess
        done_val = shop_done if shop_done is not None else orders_cnt

        def _fmt_channel_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
            out = []
            for r in rows:
                s = _i(r.get("sessions"))
                atc = _i(r.get("add_to_cart_sessions"))
                p = _i(r.get("purchases"))
                out.append(
                    {
                        "channel": str(r.get("channel") or "Unknown"),
                        "sessions": s,
                        "users": _i(r.get("total_users")),
                        "engaged_sessions": _i(r.get("engaged_sessions")),
                        "bounce_rate": _r4(_f(r.get("bounce_rate"))),
                        "engagement_rate": _r4(_f(r.get("engagement_rate"))),
                        "page_views": _i(r.get("page_views")),
                        "atc_sessions": atc,
                        "atc_rate": _r4(_safe_div(atc, s)),
                        "purchases": p,
                        "cvr": _r4(_safe_div(p, s)),
                    }
                )
            out.sort(key=lambda x: x["sessions"], reverse=True)
            return out

        def _fmt_device_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
            out = []
            for r in rows:
                s = _i(r.get("sessions"))
                atc = _i(r.get("add_to_cart_sessions"))
                p = _i(r.get("purchases"))
                out.append(
                    {
                        "device": str(r.get("device") or "unknown").capitalize(),
                        "sessions": s,
                        "users": _i(r.get("total_users")),
                        "bounce_rate": _r4(_f(r.get("bounce_rate"))),
                        "engagement_rate": _r4(_f(r.get("engagement_rate"))),
                        "atc_sessions": atc,
                        "atc_rate": _r4(_safe_div(atc, s)),
                        "purchases": p,
                        "cvr": _r4(_safe_div(p, s)),
                    }
                )
            out.sort(key=lambda x: x["sessions"], reverse=True)
            return out

        def _fmt_sm_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
            out = []
            for r in rows[:25]:
                s = _i(r.get("sessions"))
                atc = _i(r.get("add_to_cart_sessions"))
                p = _i(r.get("purchases"))
                out.append(
                    {
                        "source_medium": str(r.get("source_medium") or r.get("session_source_medium") or "(not set)"),
                        "sessions": s,
                        "bounce_rate": _r4(_f(r.get("bounce_rate"))),
                        "atc_sessions": atc,
                        "atc_rate": _r4(_safe_div(atc, s)),
                        "purchases": p,
                        "cvr": _r4(_safe_div(p, s)),
                    }
                )
            out.sort(key=lambda x: x["sessions"], reverse=True)
            return out

        # Category breakdown for this window (joining full-window Shopify PDP sessions + GA4 PDP ATC + Shopify Orders)
        cat_funnel: dict[str, dict[str, Any]] = defaultdict(
            lambda: {"category": "", "pdp_views": 0, "atc": 0, "checkout_started": 0, "orders": 0, "units": 0, "net_sales": 0.0, "discounts": 0.0}
        )
        lp_for_cat = shop_lp_win.get(wk if wk != "bfcm" else "2026-11") or {}
        ga4_atc_for_cat = ga4_pdp_atc_win.get(wk if wk != "bfcm" else "2026-11") or {}
        for lpath, lrec in lp_for_cat.items():
            if not lpath.startswith("/products/"):
                continue
            h = lpath.split("/products/", 1)[1].strip("/")
            ci = prod_by_handle.get(h) or {}
            ctype = ci.get("product_type") or "Other Furniture"
            cf = cat_funnel[ctype]
            cf["category"] = ctype
            cf["pdp_views"] += lrec["sessions"]
            cf["atc"] += ga4_atc_for_cat.get(h, 0)
        for ctype, co in cat_orders_win[wk].items():
            cf = cat_funnel[ctype]
            cf["category"] = ctype
            cf["orders"] += len(co["orders"])
            cf["units"] += co["units"]
            cf["net_sales"] += co["net_sales"]
            cf["discounts"] += co["discounts"]
        cat_rows = []
        for cf in cat_funnel.values():
            views = cf["pdp_views"]
            cat_rows.append(
                {
                    "category": cf["category"],
                    "pdp_views": views,
                    "atc": cf["atc"],
                    "checkout_started": cf["checkout_started"],
                    "orders": cf["orders"],
                    "units": cf["units"],
                    "net_sales": _r2(cf["net_sales"]),
                    "aov": _r2(_safe_div(cf["net_sales"], cf["orders"])),
                    "atc_rate": _r4(_safe_div(cf["atc"], views)) if views > 0 else None,
                    "cvr": _r4(_safe_div(cf["orders"], views)) if views > 0 else None,
                    "rpv": _r2(_safe_div(cf["net_sales"], views)) if views > 0 else None,
                }
            )
        cat_rows.sort(key=lambda x: (x["net_sales"] or 0, x["pdp_views"] or 0), reverse=True)

        module1_windows[wk] = {
            "funnel_primary": {
                "source_note": "Shopify 原生会话漏斗 + GA4/Attribuly 商品详情页到达率对齐（各阶段为独立会话计数）" if shop_sess else "GA4 去机器人会话 + Shopify 真实成交订单",
                "pdp_stage_source": pdp_source,
                "stages": [
                    {
                        "key": "sessions",
                        "label": "网站访问 Sessions",
                        "count": base_sessions,
                        "step_rate": 1.0,
                        "overall_rate": 1.0,
                        "benchmark_step_rate": 1.0,
                        "troubleshoot": "流量渠道结构、移动端加载速度（LCP）、广告落地页匹配度",
                    },
                    {
                        "key": "pdp_views",
                        "label": "商品详情页访问 PDP",
                        "count": pdp_sess_val,
                        "step_rate": _r4(_safe_div(pdp_sess_val, base_sessions)),
                        "overall_rate": _r4(_safe_div(pdp_sess_val, base_sessions)),
                        "benchmark_step_rate": 0.65,
                        "troubleshoot": "首页、导航、分类页、商品推荐、移动端首屏速度",
                    },
                    {
                        "key": "add_to_cart",
                        "label": "加入购物车 ATC",
                        "count": atc_val,
                        "step_rate": _r4(_safe_div(atc_val, pdp_sess_val)) if pdp_sess_val else None,
                        "overall_rate": _r4(_safe_div(atc_val, base_sessions)),
                        "benchmark_step_rate": 0.10,
                        "troubleshoot": "价格竞争力、场景图/尺寸图、卖点、评价、配送承诺、分期付款提示",
                    },
                    {
                        "key": "checkout",
                        "label": "发起结账 Checkout",
                        "count": chk_val,
                        "step_rate": _r4(_safe_div(chk_val, atc_val)) if atc_val else None,
                        "overall_rate": _r4(_safe_div(chk_val, base_sessions)),
                        "benchmark_step_rate": 0.55,
                        "troubleshoot": "购物车体验、优惠券输入框、运费/税费透明度、关联推荐干扰",
                    },
                    {
                        "key": "purchase",
                        "label": "完成购买 Purchase",
                        "count": done_val,
                        "step_rate": _r4(_safe_div(done_val, chk_val)) if chk_val else None,
                        "overall_rate": _r4(_safe_div(done_val, base_sessions)),
                        "benchmark_step_rate": 0.60,
                        "troubleshoot": "支付方式（Shop Pay/Affirm/Klarna）、运费门槛、配送时效、结账异常",
                    },
                ],
                "ga4_checkout_micro": {
                    "begin_checkout": ga4_begin_chk_sess,
                    "add_shipping_info": ga4_add_ship_sess,
                    "add_payment_info": ga4_add_pay_sess,
                    "purchases": ga4_purch_flt,
                },
                "attribuly_checkout_micro": attr_micro_funnel_win[wk],
            },
            "by_channel_filtered": _fmt_channel_rows(ga4_ch_flt.get("rows") or []),
            "by_channel_raw": _fmt_channel_rows(ga4_ch_raw.get("rows") or []),
            "by_source_medium": _fmt_sm_rows(ga4_sm_flt.get("rows") or []),
            "by_device_filtered": _fmt_device_rows(ga4_dev_flt.get("rows") or []),
            "by_device_raw": _fmt_device_rows(ga4_dev_raw.get("rows") or []),
            "by_category": cat_rows[:30],
            "by_state": geo_by_window.get(wk, geo_by_window.get("q4_total", []))[:55],
            "customer_split": {
                "new_customers": new_cust,
                "returning_customers": ret_cust,
                "returning_customer_rate": _r4(ret_rate) if ret_rate is not None else None,
            },
        }

    # Add landing pages & Shopify order attribution to Module 1
    landing_pages_out = []
    for p, rec in shop_lp_q4.items():
        s = rec["sessions"]
        if s < 20:
            continue
        op = onpage_by_path.get(p.rstrip("/").lower() or "/") or {}
        al = attr_lp_agg.get(p) or {}
        page_type = (
            "首页 Homepage"
            if p in ("/", "")
            else "商品页 PDP"
            if p.startswith("/products/")
            else "分类页 Collection"
            if p.startswith("/collections/")
            else "搜索页 Search"
            if p.startswith("/search")
            else "博客/内容页 Blog/Page"
            if p.startswith(("/blogs/", "/pages/"))
            else "其他页面"
        )
        landing_pages_out.append(
            {
                "path": p,
                "page_type": page_type,
                "sessions": s,
                "bounces": rec["bounces"],
                "bounce_rate": _r4(_safe_div(rec["bounces"], s)),
                "atc_sessions": rec["atc"],
                "atc_rate": _r4(_safe_div(rec["atc"], s)),
                "checkout_sessions": rec["checkout"],
                "orders": rec["orders"],
                "cvr": _r4(_safe_div(rec["orders"], s)),
                "attribuly_revenue": _r2(al.get("revenue")) if al else None,
                "load_time_ms": op.get("load_time_ms"),
                "onpage_score": op.get("onpage_score"),
            }
        )
    landing_pages_out.sort(key=lambda x: x["sessions"], reverse=True)

    # Order attribution summary (New vs Returning + Channels)
    order_attr_summary = (raw.get("order_attr_ch") or {}).get("data") or {}
    order_attr_utms = ((raw.get("order_attr_utm") or {}).get("data") or {}).get("rows") or []
    align_attr_dec = (raw.get("align_attr_dec") or {}).get("data") or {}

    # === MODULE 2: PDP DIAGNOSTIC BOARD (with Potential Revenue Uplift) ===
    module2_pdp_windows: dict[str, dict[str, Any]] = {}
    for wk in ("q4_total", "2026-10", "2026-11", "2026-12"):
        days_in_win = executive_kpis[wk]["days"]
        monthly_scale = 30.0 / max(1, days_in_win)
        lp_win = shop_lp_win.get(wk) or {}
        ga4_atc_w = ga4_pdp_atc_win.get(wk) or {}

        # Include products from Shopify Orders, Attribuly, AND high-traffic Shopify /products/<handle> landing pages!
        pkeys = set(attr_prod_win[wk].keys()) | set(prod_orders_win[wk].keys())
        lp_handle_to_pid: dict[str, str] = {}
        for lpath, lrec in lp_win.items():
            if lpath.startswith("/products/") and lrec["sessions"] >= 20:
                h = lpath.split("/products/", 1)[1].split("?")[0].strip("/")
                ci = prod_by_handle.get(h)
                if ci and ci.get("product_id"):
                    pkeys.add(ci["product_id"])
                    lp_handle_to_pid[h] = ci["product_id"]
                else:
                    pkeys.add(f"handle:{h}")

        raw_rows: list[dict[str, Any]] = []
        cat_cvrs: dict[str, list[float]] = defaultdict(list)

        for pkey in pkeys:
            if pkey.startswith("handle:"):
                handle = pkey.split("handle:", 1)[1]
                ap, po, pid, sku = {}, {}, "", ""
                cinfo = prod_by_handle.get(handle) or {}
                title = cinfo.get("title") or handle.replace("-", " ").title()
            else:
                ap = attr_prod_win[wk].get(pkey) or {}
                po = prod_orders_win[wk].get(pkey) or {}
                pid = ap.get("product_id") or po.get("product_id") or (pkey if pkey.isdigit() else "")
                sku = ap.get("sku") or po.get("sku") or ""
                cinfo = prod_by_id.get(pid) or prod_by_sku.get(sku) or {}
                handle = cinfo.get("handle") or ""
                title = po.get("title") or ap.get("product_name") or cinfo.get("title") or sku or pkey

            category = po.get("category") or cinfo.get("product_type") or "Uncategorized"
            if category == "Uncategorized" and cinfo.get("product_type"):
                category = cinfo["product_type"]

            pdp_path = f"/products/{handle}" if handle else ""
            lp_rec = lp_win.get(pdp_path) if pdp_path else None
            shop_pdp_sessions = _i(lp_rec["sessions"]) if lp_rec else 0
            # Use full-window Shopify /products/<handle> sessions as apples-to-apples denominator!
            # Only fall back to Attribuly views if product has 0 landing sessions AND we have orders/views
            visits = shop_pdp_sessions
            uniq_visitors = visits
            ga4_atc_ev = ga4_atc_w.get(handle, 0) if handle else 0
            atc_cnt = ga4_atc_ev if ga4_atc_ev > 0 else _i(ap.get("atc"))
            chk_started = _i(ap.get("checkout_started"))
            chk_done = _i(ap.get("checkout_completed"))
            orders_cnt = _i(po.get("orders"))
            units_sold = _i(po.get("units"))
            net_sales = _f(po.get("net_sales"))
            gross_sales = _f(po.get("gross_sales"))
            refunds = _f(po.get("refunds"))
            discounts = _f(po.get("discounts"))

            bounce_rate = (
                _r4(_safe_div(lp_rec["bounces"], lp_rec["sessions"]))
                if (lp_rec and lp_rec["sessions"] >= 10 and lp_rec["bounces"] > 0)
                else None
            )
            op = onpage_by_path.get(pdp_path) if pdp_path else None

            if visits < 30:
                continue

            # Best available AOV: actual order AOV, else catalog price
            aov = _safe_div(net_sales, orders_cnt) if orders_cnt > 0 else (cinfo.get("price") or 0.0)
            if not aov or aov <= 0:
                aov = cinfo.get("price") or 0.0
            cvr = _safe_div(orders_cnt, visits) if visits > 0 else None
            # Guard against rare multi-SKU internal-navigation purchases exceeding landing-only sessions
            if cvr is not None and cvr > 0.15:
                cvr = None
            atc_rate = _safe_div(atc_cnt, visits) if visits > 0 else None
            if atc_rate is not None and atc_rate > 0.50:
                atc_rate = None
            rpv = _safe_div(net_sales, visits) if visits > 0 else None

            if visits >= 80 and cvr is not None and cvr > 0:
                cat_cvrs[category].append(cvr)

            raw_rows.append(
                {
                    "product_id": pid or pkey,
                    "handle": handle,
                    "url": f"https://belleze.com/products/{handle}" if handle else None,
                    "title": title,
                    "sku": sku,
                    "category": category,
                    "status": cinfo.get("status") or "ACTIVE",
                    "price": _r2(cinfo.get("price")) if cinfo.get("price") else None,
                    "visits": visits,
                    "monthly_visits": round(visits * monthly_scale),
                    "unique_visitors": uniq_visitors,
                    "atc_count": atc_cnt,
                    "atc_rate": _r4(atc_rate),
                    "checkout_started": chk_started,
                    "checkout_completed": chk_done,
                    "orders": orders_cnt,
                    "units_sold": units_sold,
                    "net_sales": _r2(net_sales),
                    "aov": _r2(aov),
                    "cvr": _r4(cvr),
                    "rpv": _r2(rpv),
                    "bounce_rate": bounce_rate,
                    "discount_rate": _r4(_safe_div(discounts, gross_sales)) if gross_sales > 0 else None,
                    "refund_rate": _r4(_safe_div(refunds, gross_sales)) if gross_sales > 0 else None,
                    "ga4_pdp_atc_events": ga4_atc_ev,
                    "ad_spend": _r2(_f(ap.get("attr_spend"))),
                    "onpage_load_ms": op.get("load_time_ms") if op else None,
                    "onpage_issues_count": len(op.get("issues") or []) if op else None,
                }
            )

        # Compute site & category realistic target CVR (75th percentile of active products, capped reasonably)
        all_pos_cvrs = [r["cvr"] for r in raw_rows if r["visits"] >= 80 and r["cvr"] and r["cvr"] > 0]
        site_median_cvr = _percentile(all_pos_cvrs, 0.50) if all_pos_cvrs else 0.008
        site_target_cvr = _percentile(all_pos_cvrs, 0.75) if all_pos_cvrs else 0.015
        visit_vals = [r["visits"] for r in raw_rows if r["visits"] >= 30]
        high_visit_thresh = max(150, int(_percentile(visit_vals, 0.65))) if visit_vals else 300

        cat_benchmarks: dict[str, dict[str, Any]] = {}
        for cat, vals in cat_cvrs.items():
            med = _percentile(vals, 0.50)
            p75 = _percentile(vals, 0.75)
            cat_benchmarks[cat] = {
                "product_count": len(vals),
                "median_cvr": _r4(med),
                "target_cvr_p75": _r4(max(p75, site_median_cvr)),
            }

        for r in raw_rows:
            cb = cat_benchmarks.get(r["category"])
            target_cvr = cb["target_cvr_p75"] if (cb and cb["product_count"] >= 3) else round(site_target_cvr, 4)
            cur_cvr = r["cvr"] or 0.0
            gap = max(0.0, target_cvr - cur_cvr)
            # Potential monthly uplift formula from user spec: Monthly_Visits * (Target_CVR - Current_CVR) * AOV
            uplift_mo = round(r["monthly_visits"] * gap * (r["aov"] or 0.0), 2)
            r["category_target_cvr"] = target_cvr
            r["potential_uplift_monthly"] = uplift_mo

            # Quadrant classification
            if r["visits"] >= high_visit_thresh and cur_cvr < site_median_cvr:
                r["quadrant"] = "HIGH_TRAFFIC_LOW_CVR"
                r["quadrant_label"] = "高流量·低转化（优先改造）"
                r["priority"] = "P0 紧急优化" if uplift_mo >= 5000 else "P1 重点优化"
                if (r["atc_rate"] or 0) < 0.03:
                    r["action_hint"] = "加购率偏低：优先优化首屏主图、核心尺寸卖点、评价区与配送时效承诺"
                else:
                    r["action_hint"] = "加购尚可但结账流失：排查运费门槛、分期金融提示（Affirm/Shop Pay）与库存变体"
            elif r["visits"] < high_visit_thresh and r["visits"] >= 40 and cur_cvr >= site_target_cvr and r["orders"] >= 2:
                r["quadrant"] = "LOW_TRAFFIC_HIGH_CVR"
                r["quadrant_label"] = "低流量·高转化（潜力放量）"
                r["priority"] = "P1 放量测试"
                r["action_hint"] = "转化效率显著高于均值：建议同步广告与 SEO 团队测试 PMax/Meta 扩量及首页坑位引流"
            elif r["visits"] >= high_visit_thresh and cur_cvr >= site_median_cvr:
                r["quadrant"] = "CORE_WINNER"
                r["quadrant_label"] = "高流量·高转化（核心支柱）"
                r["priority"] = "P2 稳盘提客单"
                r["action_hint"] = "核心现金流爆品：通过关联搭配（Bundle/Cross-sell）与评价维护提升客单价与利润率"
            else:
                r["quadrant"] = "WATCHLIST"
                r["quadrant_label"] = "常规观察"
                r["priority"] = "P3 持续观察"
                r["action_hint"] = "保持库存与价格监控，结合季节需求评估是否进入主推池"

        raw_rows.sort(key=lambda x: (x["potential_uplift_monthly"], x["visits"]), reverse=True)
        high_low = [r for r in raw_rows if r["quadrant"] == "HIGH_TRAFFIC_LOW_CVR"]
        low_high = sorted([r for r in raw_rows if r["quadrant"] == "LOW_TRAFFIC_HIGH_CVR"], key=lambda x: (x["cvr"] or 0, x["net_sales"] or 0), reverse=True)
        total_uplift = round(sum(r["potential_uplift_monthly"] for r in high_low[:20]), 2)

        module2_pdp_windows[wk] = {
            "summary": {
                "total_products_tracked": len(raw_rows),
                "site_median_cvr": _r4(site_median_cvr),
                "site_target_cvr_p75": _r4(site_target_cvr),
                "high_traffic_threshold_visits": high_visit_thresh,
                "high_traffic_low_cvr_count": len(high_low),
                "low_traffic_high_cvr_count": len(low_high),
                "top20_monthly_uplift_usd": total_uplift,
            },
            "category_benchmarks": cat_benchmarks,
            "products": raw_rows[:120],
        }

    # === MODULE 3: ON-SITE USER BEHAVIOR BOARD ===
    ss_all = (raw.get("site_search_all") or {}).get("data") or {}
    ss_nores = (raw.get("site_search_nores") or {}).get("data") or {}
    ss_clicks = (raw.get("site_search_clicks") or {}).get("data") or {}
    ss_monthly = (raw.get("site_search_monthly") or {}).get("data") or {}

    ga4_ev_q4 = ((raw.get("ga4_events_q4_total") or {}).get("data") or {}).get("rows") or []
    ga4_atc_pages_data = (raw.get("ga4_atc_pages_q4") or {}).get("data") or {}
    lh_items = ((raw.get("lighthouse") or {}).get("data") or {}).get("items") or []
    gsc_m_data = (raw.get("gsc_monthly") or {}).get("data") or {}
    gsc_m_rows = gsc_m_data.get("periods") or gsc_m_data.get("rows") or gsc_m_data.get("items") or []
    gsc_q_rows = ((raw.get("gsc_queries") or {}).get("data") or {}).get("rows") or ((raw.get("gsc_queries") or {}).get("data") or {}).get("items") or []
    wc_data = (raw.get("website_changes") or {}).get("data") or {}

    # Klaviyo flows aggregated across Q4 partitions (rows[].messages[].statistics)
    klaviyo_flows_agg: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"flow_name": "", "category": "", "recipients": 0, "opens": 0, "clicks": 0, "conversions": 0, "revenue": 0.0}
    )
    for kkey in ("klaviyo_oct_flows", "klaviyo_nov_flows", "klaviyo_dec_flows"):
        fdata = (raw.get(kkey) or {}).get("data") or {}
        for fl in fdata.get("rows") or fdata.get("flows") or []:
            fname = str(fl.get("name") or fl.get("flow_name") or "Unknown Flow")
            fcat = str(fl.get("flow_type") or fl.get("flow_category") or fl.get("category") or "OTHER")
            rec = klaviyo_flows_agg[fname]
            rec["flow_name"] = fname
            rec["category"] = fcat
            msgs = fl.get("messages") or []
            if msgs:
                for msg in msgs:
                    st = msg.get("statistics") or msg
                    rec["recipients"] += _i(st.get("delivered") or st.get("recipients"))
                    rec["opens"] += _i(st.get("opens_unique"))
                    rec["clicks"] += _i(st.get("clicks_unique"))
                    rec["conversions"] += _i(st.get("conversions"))
                    rec["revenue"] += _f(st.get("conversion_value"))
            else:
                st = fl.get("statistics") or fl
                rec["recipients"] += _i(st.get("delivered") or st.get("recipients"))
                rec["opens"] += _i(st.get("opens_unique"))
                rec["clicks"] += _i(st.get("clicks_unique"))
                rec["conversions"] += _i(st.get("conversions"))
                rec["revenue"] += _f(st.get("conversion_value"))
    klaviyo_flows_list = sorted(
        [
            {
                **v,
                "revenue": _r2(v["revenue"]),
                "open_rate": _r4(_safe_div(v["opens"], v["recipients"])),
                "click_rate": _r4(_safe_div(v["clicks"], v["recipients"])),
                "conv_rate": _r4(_safe_div(v["conversions"], v["recipients"])),
            }
            for v in klaviyo_flows_agg.values()
            if v["recipients"] > 0 or v["revenue"] > 0
        ],
        key=lambda x: x["revenue"],
        reverse=True,
    )

    # OnPage technical issues summary
    issue_counts: dict[str, int] = defaultdict(int)
    broken_pages = []
    slowest_pages = []
    for op in onpage_all_items:
        for iss in op.get("issues") or []:
            issue_counts[str(iss)] += 1
        if op.get("is_broken") or (_i(op.get("status_code")) >= 400):
            broken_pages.append(
                {"url": op.get("url"), "status_code": op.get("status_code"), "issues": op.get("issues") or []}
            )
        slowest_pages.append(
            {
                "url": op.get("url"),
                "path": urllib.parse.urlparse(str(op.get("url") or "")).path or "/",
                "status_code": op.get("status_code"),
                "load_time_ms": op.get("load_time_ms"),
                "onpage_score": op.get("onpage_score"),
                "issues": op.get("issues") or [],
            }
        )
    slowest_pages.sort(key=lambda x: _f(x.get("load_time_ms")), reverse=True)

    module3_behavior = {
        "homepage": {
            "landing_metrics": next((x for x in landing_pages_out if x["path"] == "/"), None),
            "non_pdp_atc_events": _i((ga4_atc_pages_data.get("summary") or {}).get("non_product_path_add_to_cart_events")),
            "non_pdp_atc_share": _r4(_f((ga4_atc_pages_data.get("summary") or {}).get("non_product_path_add_to_cart_share"))),
            "gap_note": "首页 Banner CTR / 模块级点击率需配置 GA4 自定义点击事件或导入 Clarity 导出 CSV",
        },
        "collection_pages": {
            "top_collections": [x for x in landing_pages_out if x["path"].startswith("/collections/")][:20],
            "gap_note": "分类页筛选器使用率 / 排序使用率需配置 GA4 自定义事件（filter_apply / sort_change）或导入 CSV",
        },
        "pdp_engagement": {
            "ga4_events": [
                {
                    "event_name": str(r.get("event_name")),
                    "event_count": _i(r.get("event_count")),
                    "sessions": _i(r.get("sessions")),
                    "key_events": _f(r.get("key_events")),
                }
                for r in ga4_ev_q4[:25]
            ],
            "pdp_vs_non_pdp_atc": {
                "product_path_atc_events": _i((ga4_atc_pages_data.get("summary") or {}).get("product_path_add_to_cart_events")),
                "non_product_path_atc_events": _i((ga4_atc_pages_data.get("summary") or {}).get("non_product_path_add_to_cart_events")),
                "total_atc_events": _i((ga4_atc_pages_data.get("summary") or {}).get("add_to_cart_events")),
            },
            "top_atc_pages": (ga4_atc_pages_data.get("rows") or [])[:20],
        },
        "site_search": {
            "summary": ss_all.get("summary") or {},
            "monthly_trend": ss_monthly.get("items") or [],
            "top_queries": (ss_all.get("items") or [])[:30],
            "zero_result_queries": (ss_nores.get("items") or [])[:30],
            "query_clicks": (ss_clicks.get("items") or [])[:30],
        },
        "cart_and_checkout": {
            "shopify_cart_to_checkout_rate": executive_kpis["q4_total"]["atc_to_checkout_shopify"],
            "shopify_checkout_completion_rate": executive_kpis["q4_total"]["checkout_to_order_shopify"],
            "shopify_cart_abandonment_rate": _r4(1.0 - executive_kpis["q4_total"]["checkout_to_order_shopify"]) if executive_kpis["q4_total"]["checkout_to_order_shopify"] is not None else None,
            "discounted_order_rate": executive_kpis["q4_total"]["discounted_order_rate"],
            "multi_item_attach_rate": executive_kpis["q4_total"]["multi_item_order_rate"],
            "klaviyo_recovery_flows": klaviyo_flows_list[:15],
            "ga4_checkout_micro": module1_windows["q4_total"]["funnel_primary"]["ga4_checkout_micro"],
            "attribuly_checkout_micro": module1_windows["q4_total"]["funnel_primary"]["attribuly_checkout_micro"],
        },
        "ux_friction": {
            "clarity_status": "NOT_CONNECTED",
            "clarity_supported_csv_fields": ["Page URL", "Sessions", "Dead Clicks %", "Rage Clicks %", "Quickbacks %", "JS Errors", "Scroll Depth %"],
            "cancel_reasons": [{"reason": k, "count": v} for k, v in sorted(cancel_reasons.items(), key=lambda x: x[1], reverse=True)],
            "onpage_issue_counts": [{"issue": k, "pages": v} for k, v in sorted(issue_counts.items(), key=lambda x: x[1], reverse=True)[:15]],
            "broken_pages": broken_pages[:20],
            "recent_site_changes": (wc_data.get("events") or wc_data.get("items") or [])[:15],
            "themes_count": len(wc_data.get("themes") or []),
            "rollouts_count": len(((raw.get("rollouts") or {}).get("data") or {}).get("items") or []),
        },
        "performance_cwv": {
            "lighthouse": lh_items,
            "slowest_pages": slowest_pages[:20],
            "gsc_monthly": gsc_m_rows,
            "gsc_top_queries": gsc_q_rows[:20],
        },
    }

    # === MODULE 4: MARKETING CAMPAIGN RETROSPECTIVE ===
    # Compute campaign wave metrics with T-14 pre-window baseline AND T+1..T+7 / T+1..T+14 post-campaign dip!
    daily_by_date = {d["date"]: d for d in daily_series}

    def _window_agg(d_start: str, d_end: str) -> dict[str, Any]:
        rows = [daily_by_date[d] for d in _date_list(d_start, d_end) if d in daily_by_date]
        n = len(rows)
        if n == 0:
            return {"days": 0, "orders": 0, "gross_sales": 0.0, "net_sales": 0.0, "discounts": 0.0, "refunds": 0.0, "sessions": 0, "ad_spend": 0.0, "daily_net_sales": 0.0, "daily_orders": 0.0}
        ns = sum(r["net_sales"] for r in rows)
        gs = sum(r["gross_sales"] for r in rows)
        oc = sum(r["orders"] for r in rows)
        dc = sum(r["discounts"] for r in rows)
        rf = sum(r["refunds"] for r in rows)
        se = sum(r["ga4_sessions_filtered"] or r["ga4_sessions_raw"] for r in rows)
        ad = sum(r["total_ad_spend"] for r in rows)
        return {
            "days": n,
            "orders": oc,
            "gross_sales": _r2(gs),
            "net_sales": _r2(ns),
            "discounts": _r2(dc),
            "refunds": _r2(rf),
            "sessions": se,
            "ad_spend": _r2(ad),
            "daily_net_sales": _r2(ns / n),
            "daily_orders": _r2(oc / n),
        }

    campaign_waves_out = []
    for w in CAMPAIGN_WAVES:
        cur = _window_agg(w["start"], w["end"])
        d0 = datetime.strptime(w["start"], "%Y-%m-%d").date()
        d1 = datetime.strptime(w["end"], "%Y-%m-%d").date()
        pre14 = _window_agg((d0 - timedelta(days=14)).strftime("%Y-%m-%d"), (d0 - timedelta(days=1)).strftime("%Y-%m-%d"))
        pre7 = _window_agg((d0 - timedelta(days=7)).strftime("%Y-%m-%d"), (d0 - timedelta(days=1)).strftime("%Y-%m-%d"))
        post7_end = min(d1 + timedelta(days=7), datetime.strptime(DATE_END, "%Y-%m-%d").date())
        post14_end = min(d1 + timedelta(days=14), datetime.strptime(DATE_END, "%Y-%m-%d").date())
        post7 = _window_agg((d1 + timedelta(days=1)).strftime("%Y-%m-%d"), post7_end.strftime("%Y-%m-%d")) if d1 < post7_end else {"days": 0, "daily_net_sales": None}
        post14 = _window_agg((d1 + timedelta(days=1)).strftime("%Y-%m-%d"), post14_end.strftime("%Y-%m-%d")) if d1 < post14_end else {"days": 0, "daily_net_sales": None}

        # Contribution Profit: Net Sales - Official Variable Cost (Purchase+Sea+Ship+Commission) - Paid Ads in window
        var_cost = cur["net_sales"] * blended_var_cost_ratio
        gross_contrib = cur["net_sales"] - var_cost
        net_contrib = gross_contrib - cur["ad_spend"]
        base_daily = pre14["daily_net_sales"] or 0.0
        lift_pct = _r4(_safe_div(cur["daily_net_sales"] - base_daily, base_daily)) if base_daily > 0 else None
        post7_vs_base = (
            _r4(_safe_div(post7["daily_net_sales"] - base_daily, base_daily))
            if (post7.get("days", 0) >= 3 and base_daily > 0 and post7["daily_net_sales"] is not None)
            else None
        )
        post7_vs_camp = (
            _r4(_safe_div(post7["daily_net_sales"] - cur["daily_net_sales"], cur["daily_net_sales"]))
            if (post7.get("days", 0) >= 3 and cur["daily_net_sales"] > 0 and post7["daily_net_sales"] is not None)
            else None
        )

        # Pull-forward / Hangover diagnosis
        if post7_vs_base is None:
            hangover_flag = "窗口刚结束（待观察 T+7 回落）"
        elif post7_vs_base < -0.15:
            hangover_flag = f"存在明显透支回落（节后7日均销较基准 {post7_vs_base*100:+.1f}%）"
        elif post7_vs_base < 0:
            hangover_flag = f"轻度节后回落（节后7日均销较基准 {post7_vs_base*100:+.1f}%）"
        else:
            hangover_flag = f"健康持续放量（节后7日均销仍高于基准 {post7_vs_base*100:+.1f}%）"

        # Top SKUs in this wave
        top_skus = sorted(wave_sku_stats[w["id"]].values(), key=lambda x: x["net_sales"], reverse=True)[:8]
        for ts in top_skus:
            ts["net_sales"] = _r2(ts["net_sales"])
            ts["discounts"] = _r2(ts["discounts"])

        campaign_waves_out.append(
            {
                "id": w["id"],
                "name": w["name"],
                "start": w["start"],
                "end": w["end"],
                "days": cur["days"],
                "mechanism": w["mechanism"],
                "gross_sales": cur["gross_sales"],
                "net_sales": cur["net_sales"],
                "daily_net_sales": cur["daily_net_sales"],
                "orders": cur["orders"],
                "sessions": cur["sessions"],
                "cvr": _r4(_safe_div(cur["orders"], cur["sessions"])),
                "aov": _r2(_safe_div(cur["net_sales"], cur["orders"])),
                "discount_cost": cur["discounts"],
                "discount_rate": _r4(_safe_div(cur["discounts"], cur["gross_sales"])),
                "ad_spend": cur["ad_spend"],
                "variable_cost_est": _r2(var_cost),
                "gross_contribution_profit": _r2(gross_contrib),
                "contribution_profit": _r2(net_contrib),
                "contribution_margin_pct": _r4(_safe_div(net_contrib, cur["net_sales"])),
                "baseline_pre14_daily_sales": base_daily,
                "baseline_pre7_daily_sales": pre7["daily_net_sales"],
                "lift_vs_baseline_pct": lift_pct,
                "incremental_sales_est": _r2((cur["daily_net_sales"] - base_daily) * cur["days"]) if base_daily > 0 else None,
                "post7_daily_sales": post7.get("daily_net_sales"),
                "post14_daily_sales": post14.get("daily_net_sales"),
                "post7_vs_baseline_pct": post7_vs_base,
                "post7_vs_campaign_pct": post7_vs_camp,
                "hangover_diagnosis": hangover_flag,
                "top_skus": top_skus,
            }
        )

    # Discount tier analysis (mechanism efficiency)
    tier_order = [
        "0% 原价成交 (无折扣)",
        "1%–8% 轻度优惠 (新人码/小额券)",
        "8%–15% 常规活动折扣",
        "15%–25% 大促深度折扣",
        "25%+ 清仓/叠加高折扣",
    ]
    discount_tiers_out = []
    for tname in tier_order:
        tr = discount_tiers_acc.get(tname)
        if not tr or tr["orders"] == 0:
            continue
        ns = tr["net_sales"]
        gs = tr["gross_sales"]
        vc = ns * blended_var_cost_ratio
        gc = ns - vc
        discount_tiers_out.append(
            {
                "tier": tname,
                "orders": tr["orders"],
                "units": tr["units"],
                "gross_sales": _r2(gs),
                "net_sales": _r2(ns),
                "aov": _r2(_safe_div(ns, tr["orders"])),
                "discount_cost": _r2(tr["discounts"]),
                "discount_rate": _r4(_safe_div(tr["discounts"], gs)),
                "gross_contribution_profit": _r2(gc),
                "gross_contribution_margin": _r4(_safe_div(gc, ns)),
                "refund_rate": _r4(_safe_div(tr["refunds"], gs)),
            }
        )

    # Klaviyo Campaigns across Q4 (rows[].statistics + groupings)
    klaviyo_campaigns_out = []
    for label_m, kkey in [("2026-10", "klaviyo_oct_camps"), ("2026-11", "klaviyo_nov_camps"), ("2026-12", "klaviyo_dec_camps")]:
        cdata = (raw.get(kkey) or {}).get("data") or {}
        for idx_c, cm in enumerate(cdata.get("rows") or cdata.get("campaigns") or [], 1):
            st = cm.get("statistics") or cm
            grp = cm.get("groupings") or {}
            recs = _i(st.get("delivered") or st.get("recipients"))
            opens = _i(st.get("opens_unique"))
            clicks = _i(st.get("clicks_unique"))
            convs = _i(st.get("conversions"))
            rev = _f(st.get("conversion_value"))
            cid = str(grp.get("campaign_id") or cm.get("campaign_id") or idx_c)
            cname = str(cm.get("campaign_name") or cm.get("name") or f"Klaviyo Campaign {label_m} #{cid[-6:]}")
            klaviyo_campaigns_out.append(
                {
                    "month": label_m,
                    "campaign_name": cname,
                    "send_date": str(cm.get("send_date") or cm.get("sent_at") or label_m)[:10],
                    "recipients": recs,
                    "open_rate": _r4(_f(st.get("open_rate")) if st.get("open_rate") is not None else _safe_div(opens, recs)),
                    "click_rate": _r4(_f(st.get("click_rate")) if st.get("click_rate") is not None else _safe_div(clicks, recs)),
                    "conversions": convs,
                    "revenue": _r2(rev),
                    "rev_per_recipient": _r4(_safe_div(rev, recs)),
                }
            )
    klaviyo_campaigns_out.sort(key=lambda x: x["revenue"], reverse=True)

    # Top Promo Products (Q4) — which SKUs benefit most from promos vs erode margin
    top_promo_products = []
    for pkey, po in prod_orders_win["q4_total"].items():
        if po["orders"] < 3:
            continue
        ns = po["net_sales"]
        gs = po["gross_sales"]
        disc = po["discounts"]
        promo_share = _safe_div(po["discounted_orders"], po["orders"])
        cat_pf = cat_profit_map.get(po["category"])
        cat_vc_ratio = (cat_pf["var_cost"] / cat_pf["sales"]) if (cat_pf and cat_pf["sales"] > 0) else blended_var_cost_ratio
        gc = ns * (1.0 - cat_vc_ratio)
        top_promo_products.append(
            {
                "product_id": po["product_id"] or pkey,
                "title": po["title"],
                "sku": po["sku"],
                "category": po["category"],
                "orders": po["orders"],
                "units": po["units"],
                "net_sales": _r2(ns),
                "discounts": _r2(disc),
                "discount_rate": _r4(_safe_div(disc, gs)),
                "promo_order_share": _r4(promo_share),
                "gross_contribution_profit": _r2(gc),
                "gross_contribution_margin": _r4(_safe_div(gc, ns)),
                "refund_rate": _r4(_safe_div(po["refunds"], gs)),
            }
        )
    top_promo_products.sort(key=lambda x: x["net_sales"], reverse=True)

    # Discount rules summary
    cat_sum_data = (raw.get("catalog_summary") or {}).get("data") or {}

    module4_campaigns = {
        "blended_variable_cost_ratio": _r4(blended_var_cost_ratio),
        "variable_cost_basis": "2026年10–11月 BELLEZE Shopify 官方普通利润表（采购 + 头程海运 + 尾程物流 + 支付佣金 / 净销售额）",
        "campaign_waves": campaign_waves_out,
        "discount_tiers": discount_tiers_out,
        "klaviyo_campaigns": klaviyo_campaigns_out[:40],
        "top_promo_products": top_promo_products[:30],
        "profit_reconciliation": {
            "governance_note": "严格遵守企业利润口径：普通利润表（profit_excel_standard）与含批发利润表（profit_excel_wholesale）分列展示，绝不相加；12月为未结月 MSKU 成本表快照。",
            "standard_monthly": [profit_std_months[m] for m in sorted(profit_std_months.keys())],
            "wholesale_monthly": [profit_wh_months[m] for m in sorted(profit_wh_months.keys())],
            "december_cost_snapshot": dec_cost_summary,
        },
        "discount_rules_summary": cat_sum_data.get("discount_rule_groups") or [],
    }

    snapshot = {
        "meta": {
            "brand": "BELLEZE",
            "domain": "belleze.com",
            "shopify_account": ACCOUNT_SHOPIFY,
            "ga4_account": ACCOUNT_GA4,
            "klaviyo_account": ACCOUNT_KLAVIYO,
            "date_start": DATE_START,
            "date_end": DATE_END,
            "baseline_start": BASELINE_START,
            "synced_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "sync_elapsed_sec": round(time.time() - t0, 1),
            "windows": [{"id": wk, "start": ds, "end": de, "label": lb} for wk, (ds, de, lb) in WINDOWS.items()],
            "data_sources": [
                {"name": "Shopify 原生订单与行为", "account": ACCOUNT_SHOPIFY, "coverage": f"{BASELINE_START} ~ {DATE_END}", "status": "CONNECTED"},
                {"name": "Google Analytics 4 (双口径)", "account": ACCOUNT_GA4, "coverage": f"{BASELINE_START} ~ {DATE_END}", "status": "CONNECTED"},
                {"name": "Attribuly 商品与结账漏斗", "account": ACCOUNT_SHOPIFY, "coverage": f"{DATE_START} ~ {DATE_END}", "status": "CONNECTED"},
                {"name": "Klaviyo 邮件活动与流程", "account": ACCOUNT_KLAVIYO, "coverage": f"2026-10-02 ~ {DATE_END}", "status": "CONNECTED"},
                {"name": "Google Search Console", "account": ACCOUNT_GSC, "coverage": f"{DATE_START} ~ {GSC_END}", "status": "CONNECTED"},
                {"name": "DataForSEO Lighthouse / OnPage", "account": "belleze.com", "coverage": "最新爬取 2026-12-09 (发布 12-29)", "status": "CONNECTED"},
                {"name": "企业利润表（普通/含批发/12月成本）", "account": "Profit Tier (BELLEZE Shopify)", "coverage": f"2026-10 ~ {dec_cutoff}", "status": "CONNECTED"},
                {"name": "Microsoft Clarity 行为热图", "account": "待接入", "coverage": "支持本地 CSV 导入补全", "status": "GAP_CSV_READY"},
            ],
            "data_gaps": [
                {
                    "id": "clarity_ux",
                    "module": "用户体验摩擦（Microsoft Clarity）",
                    "missing_metrics": ["无效点击 Dead Clicks", "反复点击 Rage Clicks", "快速返回 Quickbacks", "JS 前端错误", "页面滚动深度热力图"],
                    "status": "NOT_CONNECTED",
                    "supports_csv_import": True,
                    "guide": "在 Microsoft Clarity 后台（Projects → belleze.com → Dashboard/Pages）导出 CSV，点击下方「导入 Clarity CSV」即可实时解析并融入本看板。",
                },
                {
                    "id": "custom_ui_clicks",
                    "module": "首页 / 分类页 / 商品页细粒度交互埋点",
                    "missing_metrics": ["首页 Banner 点击率", "推荐模块点击率", "分类页筛选器使用率", "排序使用率", "商品页图库/规格切换点击"],
                    "status": "CUSTOM_EVENT_REQUIRED",
                    "supports_csv_import": True,
                    "guide": "建议通过 GTM/Shopify Customer Events 部署 GA4 自定义事件（banner_click / filter_apply / sort_change / pdp_gallery_interact / variant_select），或直接上传 GA4 事件导出 CSV。",
                },
            ],
        },
        "executive_kpis": executive_kpis,
        "daily_series": daily_series,
        "module1_funnel": {
            "windows": module1_windows,
            "landing_pages_q4": landing_pages_out[:60],
            "order_attribution_q4": order_attr_summary,
            "utm_campaigns_q4": order_attr_utms[:30],
            "align_v2_dec": align_attr_dec,
        },
        "module2_pdp": module2_pdp_windows,
        "module3_behavior": module3_behavior,
        "module4_campaigns": module4_campaigns,
    }

    # Preserve live Microsoft Clarity telemetry if previously synced into the existing snapshot
    if output_path.is_file():
        try:
            prev = json.loads(output_path.read_text(encoding="utf-8"))
            prev_clarity = (prev.get("module3_behavior") or {}).get("clarity_live")
            if prev_clarity and prev_clarity.get("status") == "CONNECTED":
                snapshot["module3_behavior"]["clarity_live"] = prev_clarity
                snapshot["module3_behavior"]["ux_friction"]["clarity_status"] = "CONNECTED"
                snapshot["module3_behavior"]["ux_friction"]["clarity_project_id"] = prev_clarity.get("project_id")
                snapshot["module3_behavior"]["ux_friction"]["clarity_synced_at_utc"] = prev_clarity.get("synced_at_utc")
                snapshot["meta"]["clarity_synced_at_utc"] = prev_clarity.get("synced_at_utc")
                for ds in snapshot["meta"].get("data_sources", []):
                    if "Clarity" in str(ds.get("name") or ""):
                        ds["name"] = "Microsoft Clarity 交互体验 API"
                        ds["account"] = f"clarity:{prev_clarity.get('project_id')} (belleze.com)"
                        ds["coverage"] = f"近72h 实时快照 ({prev_clarity.get('capture_date_utc')} 同步) + 每日历史归档"
                        ds["status"] = "CONNECTED"
                # Re-attach per-PDP clarity metrics by handle
                by_h = {p.get("handle"): p for p in prev_clarity.get("top_pages", []) if p.get("handle")}
                for wobj in snapshot.get("module2_pdp", {}).values():
                    if isinstance(wobj, dict) and isinstance(wobj.get("products"), list):
                        for prod in wobj["products"]:
                            cp = by_h.get(str(prod.get("handle") or "").lower())
                            if cp:
                                prod["clarity"] = {
                                    "sessions_72h": cp.get("sessions"),
                                    "friction_sessions_72h": cp.get("friction_sessions"),
                                    "script_error_pct": cp.get("script_error_pct"),
                                    "quickback_pct": cp.get("quickback_pct"),
                                    "dead_click_pct": cp.get("dead_click_pct"),
                                    "error_click_pct": cp.get("error_click_pct"),
                                    "avg_scroll_depth": cp.get("avg_scroll_depth"),
                                    "active_time_sec": cp.get("active_time_sec"),
                                    "friction_tags": cp.get("friction_tags") or [],
                                    "friction_score": cp.get("friction_score"),
                                    "cro_fix_hint": cp.get("cro_fix_hint"),
                                    "mobile_metrics": cp.get("mobile_metrics"),
                                }
        except Exception:
            pass

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")
    size_kb = round(output_path.stat().st_size / 1024, 1)
    print(f"[5/5] Sync complete in {snapshot['meta']['sync_elapsed_sec']}s -> {output_path} ({size_kb} KB)")
    return snapshot


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync BELLEZE DTC Q4 2026 operational metrics from Enterprise Data MCP")
    parser.add_argument(
        "--out",
        default=str(Path(__file__).resolve().parent.parent / "data" / "belleze-dtc-snapshot.json"),
        help="Output JSON snapshot path",
    )
    args = parser.parse_args()
    sync_all(Path(args.out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
