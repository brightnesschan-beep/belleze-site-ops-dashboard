#!/usr/bin/env python3
"""Sync live Microsoft Clarity UX metrics (Project s5zc95nuv5) into BELLEZE DTC Dashboard.

Design & Governance:
- Respects Clarity Data Export API strict quota (10 requests/project/day):
  Uses 5 targeted calls (URL, Device, ChannelxDevice, URLxDevice, OSxBrowser) with numOfDays=3.
- Saves raw JSON responses immediately so parsing/joining can be re-run with --from-cache (0 API calls).
- Verifies returned URLs belong to belleze.com before mutating belleze-dtc-snapshot.json (prevents cross-store pollution).
- Appends daily rollups to data/clarity-history.json to build historical UX trends beyond Clarity's 3-day API window.
- NEVER logs, prints, or stores BELLEZE_CLARITY_API_TOKEN or CLARITY_API_TOKEN.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

API_ENDPOINT = "https://www.clarity.ms/export-data/api/v1/project-live-insights"
CLARITY_PROJECT_ID = "s5zc95nuv5"
EXPECTED_HOST = "belleze.com"

SCRIPT_DIR = Path(__file__).resolve().parent
SITE_OPS_DIR = SCRIPT_DIR.parent
DEFAULT_SNAPSHOT = SITE_OPS_DIR / "data" / "belleze-dtc-snapshot.json"
DEFAULT_HISTORY = SITE_OPS_DIR / "data" / "clarity-history.json"
DEFAULT_RAW_DIR = Path(
    "/home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/"
    "e45f101f-a79d-44aa-9a4f-6a8c15ccdddd/scratch/clarity_raw"
)

# 5 targeted API calls (leaves 5/10 daily quota untouched)
QUERIES = [
    ("url", {"numOfDays": "3", "dimension1": "URL"}),
    ("device", {"numOfDays": "3", "dimension1": "Device"}),
    ("channel_device", {"numOfDays": "3", "dimension1": "Channel", "dimension2": "Device"}),
    ("url_device", {"numOfDays": "3", "dimension1": "URL", "dimension2": "Device"}),
    ("os_browser", {"numOfDays": "3", "dimension1": "OS", "dimension2": "Browser"}),
]


def safe_float(val: Any, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        v = float(val)
        return default if (math.isnan(v) or math.isinf(v)) else v
    except (TypeError, ValueError):
        return default


def safe_int(val: Any, default: int = 0) -> int:
    return int(round(safe_float(val, float(default))))


def opt_pct(val: Any) -> float | None:
    if val is None or val == "":
        return None
    return round(safe_float(val) / 100.0, 4)


def redact(text: str, token: str) -> str:
    if token and token in text:
        text = text.replace(token, "[REDACTED]")
    text = re.sub(r"Bearer\s+[A-Za-z0-9._-]+", "Bearer [REDACTED]", text)
    text = re.sub(r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", "[JWT_REDACTED]", text)
    return text


def fetch_clarity_query(params: dict[str, str], token: str) -> tuple[int, Any]:
    qs = urllib.parse.urlencode(params)
    url = f"{API_ENDPOINT}?{qs}"
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "BELLEZE-DTC-SiteOps/1.0",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8", errors="replace"))
    except urllib.error.HTTPError as e:
        err_body = ""
        try:
            err_body = e.read().decode("utf-8", errors="replace")[:400]
        except Exception:
            pass
        return e.code, {"error": redact(err_body, token)}
    except Exception as e:
        return 0, {"error": redact(str(e), token)}


def normalize_url_path(raw_url: str) -> tuple[str, str]:
    if not raw_url:
        return "", ""
    u = raw_url.strip()
    if not u.startswith(("http://", "https://")):
        u = "https://" + u.lstrip("/")
    parsed = urllib.parse.urlparse(u)
    host = (parsed.netloc or "").lower().removeprefix("www.")
    path = parsed.path or "/"
    if len(path) > 1 and path.endswith("/"):
        path = path.rstrip("/")
    return host, path


def classify_page_type(path: str) -> str:
    p = (path or "/").lower()
    if p in ("", "/"):
        return "首页 Homepage"
    if "/products/" in p:
        return "商品页 PDP"
    if "/collections" in p:
        return "分类页 Collection"
    if p.startswith("/cart") or "/checkouts" in p or "/checkout" in p:
        return "购物车/结账 Cart"
    if p.startswith("/search"):
        return "站内搜索 Search"
    if p.startswith("/pages/product-studio"):
        return "BELLEZE Studio"
    if p.startswith("/blogs") or p.startswith("/pages"):
        return "内容/活动页 Content"
    if p.startswith("/account") or p.startswith("/orders") or p.startswith("/apps"):
        return "账户/工具 Account"
    return "其他页面 Other"


def extract_product_handle(path: str) -> str | None:
    m = re.search(r"/products/([^/?#]+)", path or "")
    return m.group(1).lower() if m else None


def map_blocks_by_dims(raw_payload: list[dict[str, Any]], dim_keys: list[str]) -> dict[tuple[str, ...], dict[str, dict[str, Any]]]:
    """Group Clarity blocks by exact dimension tuple -> {metricName: row}."""
    grouped: dict[tuple[str, ...], dict[str, dict[str, Any]]] = defaultdict(dict)
    for block in raw_payload:
        if not isinstance(block, dict):
            continue
        mname = str(block.get("metricName") or "").strip()
        for row in block.get("information") or []:
            if not isinstance(row, dict):
                continue
            key = tuple(str(row.get(dk, "") or "") for dk in dim_keys)
            grouped[key][mname] = row
    return grouped


def parse_segment_metrics(ms: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Convert raw Clarity metric dict for a single Device / ChannelxDevice / OSxBrowser bucket.

    Note verified directly on s5zc95nuv5 live data:
    - Traffic.totalSessionCount == ScriptErrorCount.sessionsCount == Human (non-bot) sessions.
    - Traffic.totalBotSessionCount is separate bot sessions (e.g. Device=Other has total=0, bot=1701).
    """
    tr = ms.get("Traffic", {})
    et = ms.get("EngagementTime", {})
    sd = ms.get("ScrollDepth", {})
    dc = ms.get("DeadClickCount", {})
    rc = ms.get("RageClickCount", {})
    qb = ms.get("QuickbackClick", {})
    se = ms.get("ScriptErrorCount", {})
    ec = ms.get("ErrorClickCount", {})
    es = ms.get("ExcessiveScroll", {})

    human_sessions = safe_int(tr.get("totalSessionCount"))
    bot_sessions = safe_int(tr.get("totalBotSessionCount"))
    total_incl_bots = human_sessions + bot_sessions
    bot_share = round(bot_sessions / total_incl_bots, 4) if total_incl_bots > 0 else 0.0

    return {
        "human_sessions": human_sessions,
        "bot_sessions": bot_sessions,
        "total_sessions_incl_bots": total_incl_bots,
        "bot_share": bot_share,
        "distinct_users": safe_int(tr.get("distinctUserCount") or tr.get("distantUserCount")),
        "pages_per_session": round(safe_float(tr.get("pagesPerSessionPercentage")), 2)
        if tr.get("pagesPerSessionPercentage") is not None
        else None,
        "total_time_sec": round(safe_float(et.get("totalTime")), 1) if et.get("totalTime") is not None else None,
        "active_time_sec": round(safe_float(et.get("activeTime")), 1) if et.get("activeTime") is not None else None,
        "avg_scroll_depth": opt_pct(sd.get("averageScrollDepth")),
        "dead_click_pct": opt_pct(dc.get("sessionsWithMetricPercentage")),
        "dead_click_count": safe_int(dc.get("subTotal")),
        "rage_click_pct": opt_pct(rc.get("sessionsWithMetricPercentage")),
        "rage_click_count": safe_int(rc.get("subTotal")),
        "quickback_pct": opt_pct(qb.get("sessionsWithMetricPercentage")),
        "quickback_count": safe_int(qb.get("subTotal")),
        "script_error_pct": opt_pct(se.get("sessionsWithMetricPercentage")),
        "script_error_count": safe_int(se.get("subTotal")),
        "error_click_pct": opt_pct(ec.get("sessionsWithMetricPercentage")),
        "error_click_count": safe_int(ec.get("subTotal")),
        "excessive_scroll_pct": opt_pct(es.get("sessionsWithMetricPercentage")),
    }


def aggregate_canonical_urls(
    raw_url: list[dict[str, Any]],
    raw_url_device: list[dict[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    """Collapse fragmented UTM/fbclid/gclid/variant URLs into canonical belleze.com paths."""
    exact_url = map_blocks_by_dims(raw_url, ["Url"])
    exact_ud = map_blocks_by_dims(raw_url_device, ["Url", "Device"])

    host_counts: dict[str, int] = defaultdict(int)
    by_path: dict[str, dict[str, Any]] = defaultdict(
        lambda: {
            "url_variants": 0,
            "friction_sessions": 0,
            "traffic_sessions": 0,
            "bot_sessions": 0,
            "js_w": 0.0,
            "js_cnt": 0,
            "qb_w": 0.0,
            "qb_cnt": 0,
            "dead_w": 0.0,
            "dead_cnt": 0,
            "rage_w": 0.0,
            "rage_cnt": 0,
            "ec_w": 0.0,
            "ec_cnt": 0,
            "scr_w": 0.0,
            "scr_n": 0,
            "act_w": 0.0,
            "tot_w": 0.0,
            "et_n": 0,
            "mobile": {"sessions": 0, "js_w": 0.0, "qb_w": 0.0, "dead_w": 0.0, "ec_w": 0.0, "scr_w": 0.0, "scr_n": 0},
            "pc": {"sessions": 0, "js_w": 0.0, "qb_w": 0.0, "dead_w": 0.0, "ec_w": 0.0, "scr_w": 0.0, "scr_n": 0},
        }
    )

    for (raw_u,), ms in exact_url.items():
        host, path = normalize_url_path(raw_u)
        f_sess = max(
            (safe_int(ms[k].get("sessionsCount")) for k in ("ScriptErrorCount", "DeadClickCount", "QuickbackClick", "ErrorClickCount") if k in ms),
            default=0,
        )
        t_sess = safe_int(ms.get("Traffic", {}).get("totalSessionCount"))
        b_sess = safe_int(ms.get("Traffic", {}).get("totalBotSessionCount"))
        host_counts[host] += max(f_sess, t_sess)
        if host != EXPECTED_HOST:
            continue

        a = by_path[path]
        a["url_variants"] += 1
        a["friction_sessions"] += f_sess
        a["traffic_sessions"] += t_sess
        a["bot_sessions"] += b_sess

        for mkey, wkey, ckey in (
            ("ScriptErrorCount", "js_w", "js_cnt"),
            ("QuickbackClick", "qb_w", "qb_cnt"),
            ("DeadClickCount", "dead_w", "dead_cnt"),
            ("RageClickCount", "rage_w", "rage_cnt"),
            ("ErrorClickCount", "ec_w", "ec_cnt"),
        ):
            if mkey in ms:
                s = safe_int(ms[mkey].get("sessionsCount"))
                a[wkey] += s * safe_float(ms[mkey].get("sessionsWithMetricPercentage")) / 100.0
                a[ckey] += safe_int(ms[mkey].get("subTotal"))

        if "ScrollDepth" in ms and ms["ScrollDepth"].get("averageScrollDepth") is not None:
            w = f_sess or t_sess or 1
            a["scr_w"] += w * safe_float(ms["ScrollDepth"].get("averageScrollDepth")) / 100.0
            a["scr_n"] += w

        if "EngagementTime" in ms:
            w = f_sess or t_sess or 1
            a["act_w"] += w * safe_float(ms["EngagementTime"].get("activeTime"))
            a["tot_w"] += w * safe_float(ms["EngagementTime"].get("totalTime"))
            a["et_n"] += w

    # Enrich Mobile vs PC breakdown per canonical path from URL x Device
    for (raw_u, dev), ms in exact_ud.items():
        host, path = normalize_url_path(raw_u)
        if host != EXPECTED_HOST:
            continue
        dev_key = "mobile" if dev == "Mobile" else ("pc" if dev == "PC" else None)
        if not dev_key:
            continue
        f_sess = max(
            (safe_int(ms[k].get("sessionsCount")) for k in ("ScriptErrorCount", "DeadClickCount", "QuickbackClick", "ErrorClickCount") if k in ms),
            default=0,
        )
        if f_sess <= 0:
            continue
        sub = by_path[path][dev_key]
        sub["sessions"] += f_sess
        if "ScriptErrorCount" in ms:
            sub["js_w"] += f_sess * safe_float(ms["ScriptErrorCount"].get("sessionsWithMetricPercentage")) / 100.0
        if "QuickbackClick" in ms:
            sub["qb_w"] += f_sess * safe_float(ms["QuickbackClick"].get("sessionsWithMetricPercentage")) / 100.0
        if "DeadClickCount" in ms:
            sub["dead_w"] += f_sess * safe_float(ms["DeadClickCount"].get("sessionsWithMetricPercentage")) / 100.0
        if "ErrorClickCount" in ms:
            sub["ec_w"] += f_sess * safe_float(ms["ErrorClickCount"].get("sessionsWithMetricPercentage")) / 100.0
        if "ScrollDepth" in ms and ms["ScrollDepth"].get("averageScrollDepth") is not None:
            sub["scr_w"] += f_sess * safe_float(ms["ScrollDepth"].get("averageScrollDepth")) / 100.0
            sub["scr_n"] += f_sess

    finalized: dict[str, dict[str, Any]] = {}
    for path, a in by_path.items():
        s = a["friction_sessions"]
        sessions_display = max(s, a["traffic_sessions"])
        js_pct = round(a["js_w"] / s, 4) if s > 0 else None
        qb_pct = round(a["qb_w"] / s, 4) if s > 0 else None
        dead_pct = round(a["dead_w"] / s, 4) if s > 0 else None
        rage_pct = round(a["rage_w"] / s, 4) if s > 0 else None
        ec_pct = round(a["ec_w"] / s, 4) if s > 0 else None
        scr = round(a["scr_w"] / a["scr_n"], 4) if a["scr_n"] > 0 else None
        act = round(a["act_w"] / a["et_n"], 1) if a["et_n"] > 0 else None
        tot = round(a["tot_w"] / a["et_n"], 1) if a["et_n"] > 0 else None

        def pack_dev(sub: dict[str, Any]) -> dict[str, Any] | None:
            ds = sub["sessions"]
            if ds <= 0:
                return None
            return {
                "sessions": ds,
                "script_error_pct": round(sub["js_w"] / ds, 4),
                "quickback_pct": round(sub["qb_w"] / ds, 4),
                "dead_click_pct": round(sub["dead_w"] / ds, 4),
                "error_click_pct": round(sub["ec_w"] / ds, 4),
                "avg_scroll_depth": round(sub["scr_w"] / sub["scr_n"], 4) if sub["scr_n"] > 0 else None,
            }

        page_type = classify_page_type(path)
        # Compute CRO friction tag & Baymard-aligned fix hint
        tags: list[str] = []
        if (qb_pct or 0) >= 0.18:
            tags.append("高快速返回 Quickback")
        if (dead_pct or 0) >= 0.03:
            tags.append("高死链点击 Dead Click")
        if (ec_pct or 0) >= 0.025:
            tags.append("高报错点击 Error Click")
        if page_type == "商品页 PDP" and scr is not None and scr <= 0.22:
            tags.append("极浅滚动 (<22%)")
        if (js_pct or 0) >= 0.85:
            tags.append("高JS报错 (>85%)")
        if not tags and (js_pct or 0) >= 0.70:
            tags.append("JS报错偏高")

        # Weighted severity score (0-100)
        sev = 0.0
        sev += min(35.0, (qb_pct or 0) * 100.0 * 0.9)
        sev += min(25.0, (dead_pct or 0) * 100.0 * 3.0)
        sev += min(20.0, (ec_pct or 0) * 100.0 * 3.5)
        sev += min(15.0, max(0.0, (js_pct or 0) - 0.5) * 30.0)
        if page_type == "商品页 PDP" and scr is not None and scr < 0.25:
            sev += (0.25 - scr) * 60.0
        sev_score = round(min(100.0, sev), 1)

        if page_type == "购物车/结账 Cart":
            fix_hint = "移除静态不可点支付 SVG 并接入 Shop Pay/Apple Pay 一键结账，补回分期文案并将移动端 Checkout 提至首屏。"
        elif page_type == "站内搜索 Search":
            fix_hint = "优化搜索响应速度（>10s 超时）、修复隐私条遮挡筛选 Apply 按钮，在商品卡补齐尺寸与星级减少往返。"
        elif page_type == "分类页 Collection":
            fix_hint = "修复移动端 Filters/Sort 抽屉点击无响应 Bug；在分类卡片补齐尺寸、电视适配与评分减少 25%–47% 往返跳回。"
        elif page_type == "商品页 PDP":
            if scr is not None and scr <= 0.22:
                fix_hint = "缩减 8,500+ DOM 节点与 50 品长轮播；将核心尺寸、多箱发货提醒与评价摘要提至 20% 视口内，取消无标签 22 图款式选框。"
            elif (dead_pct or 0) >= 0.03 or (ec_pct or 0) >= 0.025:
                fix_hint = "排查 404 的 Firework 视频嵌入与静态信任/支付徽章死链点击，清理右侧 $30 OFF 悬浮条对按钮的遮挡。"
            else:
                fix_hint = "修复 Firework 404 与 Web Pixel 未捕获异常，优化规格切换反馈与首屏 LCP 加载速度。"
        elif page_type == "首页 Homepage":
            fix_hint = "缩小移动端隐私弹窗（当前遮挡 27% 屏高）、修复 Hero 轮播点遮挡按钮及拼写错误，加速首屏 LCP。"
        else:
            fix_hint = "排查高发 JS 脚本报错与移动端遮挡元素，检查 Clarity 录屏定位点击流失点。"

        finalized[path] = {
            "path": path,
            "url": f"https://{EXPECTED_HOST}{path}",
            "page_type": page_type,
            "handle": extract_product_handle(path),
            "url_variants_merged": a["url_variants"],
            "sessions": sessions_display,
            "friction_sessions": s,
            "traffic_sessions": a["traffic_sessions"],
            "bot_sessions": a["bot_sessions"],
            "script_error_pct": js_pct,
            "script_error_count": a["js_cnt"],
            "quickback_pct": qb_pct,
            "quickback_count": a["qb_cnt"],
            "dead_click_pct": dead_pct,
            "dead_click_count": a["dead_cnt"],
            "rage_click_pct": rage_pct,
            "rage_click_count": a["rage_cnt"],
            "error_click_pct": ec_pct,
            "error_click_count": a["ec_cnt"],
            "avg_scroll_depth": scr,
            "active_time_sec": act,
            "total_time_sec": tot,
            "mobile_metrics": pack_dev(a["mobile"]),
            "pc_metrics": pack_dev(a["pc"]),
            "friction_tags": tags,
            "friction_score": sev_score,
            "cro_fix_hint": fix_hint,
        }

    return finalized, dict(host_counts)


def build_live_audit_playbooks() -> list[dict[str, Any]]:
    """Empirical P0/P1/P2 CRO findings grounded in Clarity s5zc95nuv5 + live belleze.com audit + Baymard."""
    return [
        {
            "id": "p0_mobile_filters_quickback",
            "priority": "P0 紧急修复",
            "area": "分类页 & 站内搜索 (Mobile)",
            "title": "移动端分类筛选/排序失效 + 商品卡缺关键信息，导致 25%–47% 高频往返跳回",
            "clarity_evidence": "Mobile /collections/living-room Quickback 达 47.4%、all-tables 36.4%、all-storage 33.3%、tv-stands 25.0%；全站 /search Quickback 达 43.2%（移动端 30.8%，滚动深达 76.9% 却反复点进退回）。",
            "live_root_cause": "实测 390×844 移动端点击 /collections/living-room 的 Filters 与 Sort by 按钮完全无响应（#facets-drawer 保持空且隐藏）；首屏先弹出全屏 $30 OFF 弹窗叠加 226px 隐私条（占 26.8% 屏高），关闭后右侧悬浮 $30 OFF 标签仍遮挡 FILTERS 按钮；/search 抽屉底部 Apply 按钮被隐私条完全遮住；且卡片仅展示图/标题/价格，缺少尺寸、评分与配送时效。",
            "baymard_benchmark": "Baymard 实证：51% 的站点移动端筛选器可用性不佳；家具等强规格品类在列表页缺失尺寸与评分会直接诱发 Pogo-Sticking（往返跳失）。",
            "fix_action": "1) 紧急修复移动端 #facets-drawer 与 Sort popover JS 绑定；2) 将隐私条压缩为紧凑底栏并将 $30 OFF 悬浮签移至非遮挡位；3) 列表卡片增加星级评分、核心宽度/适配电视尺寸角标与快捷预览。",
            "expected_impact": "预计可将核心分类与搜索页 Quickback 从 30%–47% 压降至 <15%，显著抬升全站 PDP 有效到达率（当前仅 29.69% vs 65% 基准）。",
        },
        {
            "id": "p0_cart_express_checkout",
            "priority": "P0 紧急修复",
            "area": "购物车 & 结账入口 (/cart)",
            "title": "静态支付图标诱发 5.0% 死链点击 + 缺少快捷结账与分期断层，放大 79.5% 结账弃购",
            "clarity_evidence": "全站加购→发起结账达 74.84%，但发起结账→成交仅 20.52%（最大漏口）；Clarity 实测 /cart 死链点击率达 5.0%、JS 报错率 80.0%（人均 3.15 次报错）。",
            "live_root_cause": "实测 /cart 结算按钮下方的 WE ACCEPT（Apple Pay / G Pay / Shop Pay 等）仅为静态不可点 <svg> 图片，且 Cart Drawer 与 /cart 均未部署真正可点的一键 Express Checkout 按钮；Shop Pay 0% APR 分期文案在 /cart 页面完全消失；移动端 /cart 上方的 Rewards 登录卡片（引导跳离至 /login）与满减条将 CHECKOUT 按钮挤出首屏。",
            "baymard_benchmark": "Baymard 结账基准：强制/诱导登录导致 18% 弃购；高客单商品（BELLEZE AOV $588）提供明确分期与快捷钱包结账可显著降低结账摩擦，平均可释放 +35% 结账转化提升空间。",
            "fix_action": "1) 将 /cart 静态支付图标替换为真正可点的 Shop Pay / Apple Pay / Google Pay / PayPal 动态结账按钮；2) 在 /cart 补齐 Shop Pay Installments 月供提示与免邮凑单推荐商品；3) 弱化/后置 Rewards 登录引导，在移动端固定吸底 CHECKOUT 主按钮。",
            "expected_impact": "若结账完成率从 20.52% 提升至 28%–35%（向 60% 基准靠拢），仅存量 Q4 结账意图即可带来每月 $100K–$200K+ 增量机会。",
        },
        {
            "id": "p0_pdp_scroll_bloat_variants",
            "priority": "P0 紧急改造",
            "area": "高流低转商品页 PDP",
            "title": "8,500+ DOM 与无标签 22 款式图导致头号 PDP 仅 15%–18% 滚动深度 & 假缺货删除线",
            "clarity_evidence": "头号高流低转品 Jagger 5-Piece（+$14,537/月，0.29% CVR）平均滚动深度仅 17.6%、活跃停留 12s、移动端 Error Click 5.6%；Jagger 105\" 3-Piece（+$7,563/月）仅 15.7% 滚动；Jagger Glass Door 仅 14.5% 滚动 + 4.5% 死链 + 4.5% 报错点击。",
            "live_root_cause": "实测 Jagger 5-Piece HTML 达 2.31 MB、DOM 高达 8,505–9,169 节点（页高 8,666px = 10.3 屏），底部嵌入 50 品超长轮播；价格至加购按钮在 18.2% 处结束，但最关键的尺寸规格（129.8\"W）与「多箱分开发货」提示默认折叠在 23.7% 手风琴内，顾客评价埋在 75.1%（6,589px）；更致命的是 5-Piece 商品页上的 5-Piece Set 选项被画了删除线（误导缺货），且 22 个 Style 缩略图完全没有文字标签。",
            "baymard_benchmark": "Baymard PDP 基准：大件家具必须首屏/近首屏可见精确尺寸与实拍比例；未标注文字的复杂变体图与虚假缺货样式直接扼杀加购意图；40% 访客会在加载 >3s 时离开（当前 Mobile LCP 13.93s）。",
            "fix_action": "1) 立即修复 5-Piece Set 误显删除线 Bug，为 22 个 Style 缩略图增加清晰文字标签或按风格分组；2) 展开核心尺寸胶囊与送达日期至加购按钮上方，在首屏价格旁强化评价锚点直达；3) 将 50 品长轮播减至 8–12 品并懒加载，砍掉一半 DOM 体积将 Mobile LCP 压向 <3s。",
            "expected_impact": "聚焦 Top 20 高流低转 PDP 改造，对应理论月度销售增量空间高达 $110,946/月（以实测 A/B 测试验证）。",
        },
        {
            "id": "p1_sitewide_js_errors",
            "priority": "P1 技术治理",
            "area": "全站前端脚本与 iOS/Meta 内置浏览器",
            "title": "86.46% 移动端会话触发 JS 脚本报错（52,064 次/72h），Meta 应用内浏览器重灾区",
            "clarity_evidence": "近 72h 全站产生 52,064 次 JS 报错（人均 4.05 次）：iOS MobileSafari 85.97%、iOS FacebookApp 89.30%（8,596 次）、iOS InstagramApp 87.29%（5,428 次）、Android FacebookApp 滚动深度仅 18.65% 且死链点击 4.27%。",
            "live_root_cause": "线上控制台捕获 3 类可立即修复的前端报错：1) 全站 PDP 嵌入的 Firework 视频接口（fireworkapi1.com/.../oQX4e5/tracking_settings）持续返回 HTTP 404；2) 桌面端首页与分类页触发 shop.app iframe CSP frame-ancestors 拦截报错；3) Shopify Web Pixel (web-pixel-1101561933) 在移动端 ITP/拦截环境下未做 try/catch 降级导致未捕获 Promise/TypeError 异常。",
            "baymard_benchmark": "Baymard 性能与信任基准：移动端 TBT 909ms + 频繁脚本异常会导致交互按钮点击延迟或假死，直接推高 Error Clicks（移动端 1.70%，桌面端 Direct 高达 4.17%）与 Meta 付费社交流量浪费。",
            "fix_action": "1) 清理或修复失效的 Firework 视频 Embed 配置（无视频 PDP 禁止加载该脚本）；2) 排查并修复 shop.app CSP 嵌套告警；3) 在 Clarity 后台 JavaScript Errors 面板按报错栈 Top 5 逐一收敛，同时延迟加载非首屏第三方营销脚本降低 TBT。",
            "expected_impact": "显著降低 Meta 付费社交流量（占全站移动端 33%+）的无效流失与 Error Clicks，提升 iOS/Android 应用内浏览器加购率。",
        },
        {
            "id": "p1_direct_returning_ux",
            "priority": "P1 体验精修",
            "area": "高意向直接/回访桌面用户 (Direct PC/Mobile)",
            "title": "高意向回访用户深度比选时出现 30.1% Quickback 与 7.05% 死链点击",
            "clarity_evidence": "Direct / PC 用户人均活跃停留 178s（总停留 496s，高意向家具比价客群），但出现全渠道最高死链点击率 7.05%、错误点击 4.17% 与 30.13% Quickback；Direct / Mobile Quickback 21.23%；BELLEZE Studio (/pages/product-studio) JS 报错 84.5%–91.9%。",
            "live_root_cause": "桌面回访客群频繁在首页、多款模块组合家具（3-Piece/5-Piece/7-Piece）与 Product Studio 之间切换比价，遇到不可点的信任/支付图标、无文字款式缩略图、缺少多件组合对比表，以及首页 Hero 轮播点遮挡 CTA 等细节摩擦。",
            "baymard_benchmark": "Baymard 对比购物基准：高客单模块化家居购买周期长，需要清晰的「套装件数/尺寸对比表」和可点击展开的配送/质保说明弹窗。",
            "fix_action": "1) 将 PDP 与 Cart 的 Free Shipping / 1 Year Warranty / 100-Day Returns 徽章改为可点击轻弹窗（消除死链点击）；2) 在 Jagger/Bijou 模块系列页加入 2–7 件套尺寸/价格对比条；3) 修复首页 Hero 文案错别字（Damond→Diamond）与轮播点按钮重叠。",
            "expected_impact": "直接提升高意向回访客群（BELLEZE 最高转化人群）的跨品对比效率与最终下单转化。",
        },
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch & merge Microsoft Clarity s5zc95nuv5 UX telemetry into BELLEZE snapshot.")
    parser.add_argument("--from-cache", action="store_true", help="Parse cached raw JSONs without consuming Clarity API quota.")
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR, help="Directory storing raw Clarity responses.")
    parser.add_argument("--snapshot", type=Path, default=DEFAULT_SNAPSHOT, help="Target belleze-dtc-snapshot.json path.")
    parser.add_argument("--history", type=Path, default=DEFAULT_HISTORY, help="Clarity daily trend history JSON path.")
    parser.add_argument("--fetch-only", action="store_true", help="Fetch raw files and print summary without editing snapshot.")
    args = parser.parse_args()

    args.raw_dir.mkdir(parents=True, exist_ok=True)
    raw_data: dict[str, Any] = {}
    calls_used = 0

    if not args.from_cache:
        token = (
            os.environ.get("BELLEZE_CLARITY_API_TOKEN", "").strip()
            or os.environ.get("CLARITY_API_TOKEN", "").strip()
        )
        token_source = "BELLEZE_CLARITY_API_TOKEN" if os.environ.get("BELLEZE_CLARITY_API_TOKEN", "").strip() else "CLARITY_API_TOKEN"
        if not token:
            print("ERROR: Neither BELLEZE_CLARITY_API_TOKEN nor CLARITY_API_TOKEN is set.", file=sys.stderr)
            return 1

        print(f"Fetching Microsoft Clarity Data Export API via {token_source} ({len(QUERIES)} calls max out of 10/day quota)...")
        for name, params in QUERIES:
            status, payload = fetch_clarity_query(params, token)
            calls_used += 1
            print(f"  [Call {calls_used}/{len(QUERIES)}] {name} ({params}) -> HTTP {status}")
            if status == 429:
                print("  RATE LIMIT HIT (HTTP 429). Aborting without retrying.", file=sys.stderr)
                return 2
            if status != 200:
                print(f"  API ERROR (HTTP {status}): {payload}", file=sys.stderr)
                return 1
            out_path = args.raw_dir / f"clarity_raw_{name}.json"
            out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            raw_data[name] = payload
            time.sleep(0.35)
    else:
        for name, _ in QUERIES:
            p = args.raw_dir / f"clarity_raw_{name}.json"
            if not p.is_file():
                print(f"ERROR: Missing cached raw file {p}", file=sys.stderr)
                return 1
            raw_data[name] = json.loads(p.read_text(encoding="utf-8"))
        print(f"Loaded {len(raw_data)} cached Clarity JSON files from {args.raw_dir} (0 API calls used).")

    # 1. Parse Device, Channel x Device, OS x Browser
    dev_grouped = map_blocks_by_dims(raw_data["device"], ["Device"])
    by_device = []
    for (dev_name,), ms in dev_grouped.items():
        row = {"device": dev_name or "Other", **parse_segment_metrics(ms)}
        by_device.append(row)
    by_device.sort(key=lambda r: (r["human_sessions"], r["bot_sessions"]), reverse=True)

    cd_grouped = map_blocks_by_dims(raw_data["channel_device"], ["Channel", "Device"])
    by_channel_device = []
    for (ch, dev), ms in cd_grouped.items():
        m = parse_segment_metrics(ms)
        if m["total_sessions_incl_bots"] < 15:
            continue
        ch_label = ch
        if ch == "Other" and dev == "Mobile":
            ch_label = "Other (含 Meta 付费社交流量)"
        elif ch == "Other" and dev == "PC":
            ch_label = "Other (含高占比桌面爬虫/外链)"
        by_channel_device.append({"channel": ch, "channel_label": ch_label, "device": dev, **m})
    by_channel_device.sort(key=lambda r: r["human_sessions"], reverse=True)

    ob_grouped = map_blocks_by_dims(raw_data["os_browser"], ["OS", "Browser"])
    by_os_browser = []
    for (osn, br), ms in ob_grouped.items():
        m = parse_segment_metrics(ms)
        if m["human_sessions"] < 15:
            continue
        by_os_browser.append({"os": osn, "browser": br, **m})
    by_os_browser.sort(key=lambda r: r["human_sessions"], reverse=True)

    # 2. Aggregate canonical belleze.com URLs
    canonical_pages, host_counts = aggregate_canonical_urls(raw_data["url"], raw_data["url_device"])
    belleze_sessions_seen = host_counts.get(EXPECTED_HOST, 0)
    if belleze_sessions_seen <= 0:
        print(f"ERROR: No {EXPECTED_HOST} sessions detected in Clarity response (hosts={host_counts}). Refusing to mutate snapshot!", file=sys.stderr)
        return 3

    # 3. Compute site-wide summary from Device totals (complete site coverage, not 1000-URL capped!)
    total_human = sum(r["human_sessions"] for r in by_device)
    total_bot = sum(r["bot_sessions"] for r in by_device)
    total_incl_bots = total_human + total_bot
    total_users = sum(r["distinct_users"] for r in by_device)
    total_js_errors = sum(r["script_error_count"] for r in by_device)
    total_dead_clicks = sum(r["dead_click_count"] for r in by_device)
    total_rage_clicks = sum(r["rage_click_count"] for r in by_device)
    total_quickbacks = sum(r["quickback_count"] for r in by_device)
    total_error_clicks = sum(r["error_click_count"] for r in by_device)

    def weighted_rate(field: str) -> float | None:
        num = sum(r["human_sessions"] * (r[field] or 0.0) for r in by_device if r[field] is not None and r["human_sessions"] > 0)
        den = sum(r["human_sessions"] for r in by_device if r[field] is not None and r["human_sessions"] > 0)
        return round(num / den, 4) if den > 0 else None

    def weighted_val(field: str) -> float | None:
        num = sum(r["human_sessions"] * (r[field] or 0.0) for r in by_device if r[field] is not None and r["human_sessions"] > 0)
        den = sum(r["human_sessions"] for r in by_device if r[field] is not None and r["human_sessions"] > 0)
        return round(num / den, 1) if den > 0 else None

    dev_idx = {r["device"]: r for r in by_device}
    mob = dev_idx.get("Mobile", {})
    pc = dev_idx.get("PC", {})

    summary = {
        "human_sessions": total_human,
        "bot_sessions": total_bot,
        "total_sessions_incl_bots": total_incl_bots,
        "bot_share": round(total_bot / total_incl_bots, 4) if total_incl_bots else 0.0,
        "distinct_users": total_users,
        "mobile_human_share": round((mob.get("human_sessions") or 0) / total_human, 4) if total_human else 0.0,
        "site_script_error_pct": weighted_rate("script_error_pct"),
        "mobile_script_error_pct": mob.get("script_error_pct"),
        "pc_script_error_pct": pc.get("script_error_pct"),
        "total_script_errors": total_js_errors,
        "script_errors_per_session": round(total_js_errors / total_human, 2) if total_human else 0.0,
        "site_quickback_pct": weighted_rate("quickback_pct"),
        "mobile_quickback_pct": mob.get("quickback_pct"),
        "pc_quickback_pct": pc.get("quickback_pct"),
        "total_quickbacks": total_quickbacks,
        "site_dead_click_pct": weighted_rate("dead_click_pct"),
        "mobile_dead_click_pct": mob.get("dead_click_pct"),
        "pc_dead_click_pct": pc.get("dead_click_pct"),
        "total_dead_clicks": total_dead_clicks,
        "site_rage_click_pct": weighted_rate("rage_click_pct"),
        "total_rage_clicks": total_rage_clicks,
        "site_error_click_pct": weighted_rate("error_click_pct"),
        "mobile_error_click_pct": mob.get("error_click_pct"),
        "pc_error_click_pct": pc.get("error_click_pct"),
        "total_error_clicks": total_error_clicks,
        "site_avg_scroll_depth": weighted_rate("avg_scroll_depth"),
        "mobile_avg_scroll_depth": mob.get("avg_scroll_depth"),
        "pc_avg_scroll_depth": pc.get("avg_scroll_depth"),
        "site_active_time_sec": weighted_val("active_time_sec"),
        "site_total_time_sec": weighted_val("total_time_sec"),
        "mobile_active_time_sec": mob.get("active_time_sec"),
        "mobile_total_time_sec": mob.get("total_time_sec"),
        "pc_active_time_sec": pc.get("active_time_sec"),
        "pc_total_time_sec": pc.get("total_time_sec"),
        "canonical_pages_tracked": len(canonical_pages),
    }

    if args.fetch_only:
        print("Clarity Summary:", json.dumps(summary, ensure_ascii=False, indent=2))
        return 0

    # 4. Load snapshot & cross-join with Q4 PDPs
    if not args.snapshot.is_file():
        print(f"ERROR: Snapshot not found at {args.snapshot}", file=sys.stderr)
        return 1
    snap = json.loads(args.snapshot.read_text(encoding="utf-8"))

    # Build handle -> Q4 PDP lookup
    pdp_q4_list = snap.get("module2_pdp", {}).get("q4_total", {}).get("products", [])
    pdp_by_handle = {str(p.get("handle") or "").lower(): p for p in pdp_q4_list if p.get("handle")}

    # Map handle -> Clarity page metrics
    clarity_by_handle: dict[str, dict[str, Any]] = {}
    for path, page in canonical_pages.items():
        h = page.get("handle")
        if h:
            clarity_by_handle[h] = page
            if h in pdp_by_handle:
                p = pdp_by_handle[h]
                page["pdp_title"] = p.get("title")
                page["pdp_sku"] = p.get("sku")
                page["pdp_category"] = p.get("category")
                page["pdp_q4_visits"] = p.get("visits")
                page["pdp_q4_cvr"] = p.get("cvr")
                page["pdp_q4_atc_rate"] = p.get("atc_rate")
                page["pdp_uplift_monthly"] = p.get("potential_uplift_monthly")
                page["pdp_quadrant"] = p.get("quadrant")

    # Enrich all module2_pdp windows with matching Clarity telemetry
    matched_q4_pdps = 0
    for wkey, wobj in (snap.get("module2_pdp") or {}).items():
        if not isinstance(wobj, dict) or not isinstance(wobj.get("products"), list):
            continue
        for prod in wobj["products"]:
            h = str(prod.get("handle") or "").lower()
            cp = clarity_by_handle.get(h)
            if cp:
                if wkey == "q4_total":
                    matched_q4_pdps += 1
                prod["clarity"] = {
                    "sessions_72h": cp["sessions"],
                    "friction_sessions_72h": cp["friction_sessions"],
                    "script_error_pct": cp["script_error_pct"],
                    "quickback_pct": cp["quickback_pct"],
                    "dead_click_pct": cp["dead_click_pct"],
                    "error_click_pct": cp["error_click_pct"],
                    "avg_scroll_depth": cp["avg_scroll_depth"],
                    "active_time_sec": cp["active_time_sec"],
                    "friction_tags": cp["friction_tags"],
                    "friction_score": cp["friction_score"],
                    "cro_fix_hint": cp["cro_fix_hint"],
                    "mobile_metrics": cp["mobile_metrics"],
                }
            else:
                prod.pop("clarity", None)

    summary["matched_q4_pdps"] = matched_q4_pdps
    summary["total_q4_pdps_tracked"] = len(pdp_q4_list)

    # 5. Aggregate template-level summary (Homepage, PDP, Collection, Search, Cart, Studio)
    pt_buckets: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"pages": 0, "sessions": 0, "f_sess": 0, "js_w": 0.0, "qb_w": 0.0, "dead_w": 0.0, "ec_w": 0.0, "scr_w": 0.0, "scr_n": 0}
    )
    for page in canonical_pages.values():
        b = pt_buckets[page["page_type"]]
        b["pages"] += 1
        b["sessions"] += page["sessions"]
        fs = page["friction_sessions"]
        if fs > 0:
            b["f_sess"] += fs
            b["js_w"] += fs * (page["script_error_pct"] or 0.0)
            b["qb_w"] += fs * (page["quickback_pct"] or 0.0)
            b["dead_w"] += fs * (page["dead_click_pct"] or 0.0)
            b["ec_w"] += fs * (page["error_click_pct"] or 0.0)
        if page["avg_scroll_depth"] is not None:
            w = fs or page["sessions"] or 1
            b["scr_w"] += w * page["avg_scroll_depth"]
            b["scr_n"] += w

    page_type_summary = []
    for ptype, b in pt_buckets.items():
        fs = b["f_sess"]
        page_type_summary.append(
            {
                "page_type": ptype,
                "pages_count": b["pages"],
                "sessions": b["sessions"],
                "friction_sessions": fs,
                "script_error_pct": round(b["js_w"] / fs, 4) if fs else None,
                "quickback_pct": round(b["qb_w"] / fs, 4) if fs else None,
                "dead_click_pct": round(b["dead_w"] / fs, 4) if fs else None,
                "error_click_pct": round(b["ec_w"] / fs, 4) if fs else None,
                "avg_scroll_depth": round(b["scr_w"] / b["scr_n"], 4) if b["scr_n"] else None,
            }
        )
    page_type_summary.sort(key=lambda r: r["sessions"], reverse=True)

    # Sort top pages: keep top 140 pages prioritizing friction_sessions, total sessions, and joined high-uplift PDPs
    all_pages_sorted = sorted(
        canonical_pages.values(),
        key=lambda r: (
            r["friction_sessions"],
            r["sessions"],
            r.get("pdp_uplift_monthly") or 0.0,
        ),
        reverse=True,
    )
    # Also ensure top 20 high-uplift Q4 PDPs that matched Clarity are always included in top_pages
    selected_paths = {p["path"] for p in all_pages_sorted[:120]}
    top_pages = list(all_pages_sorted[:120])
    for p in sorted(
        [x for x in canonical_pages.values() if (x.get("pdp_uplift_monthly") or 0) > 0],
        key=lambda x: x["pdp_uplift_monthly"],
        reverse=True,
    )[:30]:
        if p["path"] not in selected_paths:
            top_pages.append(p)
            selected_paths.add(p["path"])

    synced_at_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    capture_date = synced_at_utc[:10]

    clarity_live = {
        "status": "CONNECTED",
        "project_id": CLARITY_PROJECT_ID,
        "domain": EXPECTED_HOST,
        "window_days": 3,
        "window_label": "近 72 小时实时 (Clarity API 滚动窗口)",
        "synced_at_utc": synced_at_utc,
        "capture_date_utc": capture_date,
        "dashboard_url": f"https://clarity.microsoft.com/projects/view/{CLARITY_PROJECT_ID}/dashboard",
        "recordings_url": f"https://clarity.microsoft.com/projects/view/{CLARITY_PROJECT_ID}/impressions",
        "heatmaps_url": f"https://clarity.microsoft.com/projects/view/{CLARITY_PROJECT_ID}/heatmaps",
        "summary": summary,
        "by_device": by_device,
        "by_channel_device": by_channel_device[:18],
        "by_os_browser": by_os_browser[:16],
        "page_type_summary": page_type_summary,
        "top_pages": top_pages,
        "live_ux_audit_findings": build_live_audit_playbooks(),
        "methodology_note": (
            "Microsoft Clarity Data Export API 返回最近 72 小时滚动窗口与全站设备/渠道/浏览器汇总（不含历史回溯、热图坐标与录屏视频）。"
            "针对 Meta/Google 广告参数（fbclid/utm/gclid）导致的 URL 碎片化，本管道已自动清洗参数并按规范路径加权聚合，"
            "同时与 BELLEZE Q4 247 款 PDP 销售增量模型交叉关联；每次同步同步归档至 data/clarity-history.json 形成趋势沉淀。"
        ),
    }

    # 6. Merge into snapshot cleanly
    m3 = snap.setdefault("module3_behavior", {})
    m3["clarity_live"] = clarity_live
    ux = m3.setdefault("ux_friction", {})
    ux["clarity_status"] = "CONNECTED"
    ux["clarity_project_id"] = CLARITY_PROJECT_ID
    ux["clarity_synced_at_utc"] = synced_at_utc

    # Update meta.data_sources & meta.data_gaps honestly
    meta = snap.setdefault("meta", {})
    meta["clarity_synced_at_utc"] = synced_at_utc
    ds_list = meta.get("data_sources", [])
    updated_ds = False
    for ds in ds_list:
        if "Clarity" in str(ds.get("name") or ""):
            ds["name"] = "Microsoft Clarity 交互体验 API"
            ds["account"] = f"clarity:{CLARITY_PROJECT_ID} (belleze.com)"
            ds["coverage"] = f"近72h 实时快照 ({capture_date} 同步) + 每日历史归档"
            ds["status"] = "CONNECTED"
            updated_ds = True
    if not updated_ds:
        ds_list.append(
            {
                "name": "Microsoft Clarity 交互体验 API",
                "account": f"clarity:{CLARITY_PROJECT_ID} (belleze.com)",
                "coverage": f"近72h 实时快照 ({capture_date} 同步) + 每日历史归档",
                "status": "CONNECTED",
            }
        )

    for gap in meta.get("data_gaps", []):
        if gap.get("id") == "clarity_ux":
            gap["status"] = "CONNECTED_72H_LIVE"
            gap["missing_metrics"] = ["30–90 天历史滚动趋势（Clarity API 仅开放近 3 天，已启用每日自动归档）", "热力图坐标与录屏回放（已提供 Clarity 后台直达入口）"]
            gap["guide"] = (
                f"Clarity 项目 {CLARITY_PROJECT_ID} 已通过官方 Data Export API 直连并接入近 72h 全站交互摩擦实数；"
                "如需分析 30–90 天长周期数据，仍可在下方上传 Clarity 后台导出的历史 CSV 文件。"
            )

    args.snapshot.write_text(json.dumps(snap, ensure_ascii=False, indent=2), encoding="utf-8")

    # 7. Append daily history archive (deduplicated by capture_date_utc)
    history_records: list[dict[str, Any]] = []
    if args.history.is_file():
        try:
            existing = json.loads(args.history.read_text(encoding="utf-8"))
            if isinstance(existing, dict) and isinstance(existing.get("snapshots"), list):
                history_records = existing["snapshots"]
        except Exception:
            history_records = []

    day_entry = {
        "capture_date_utc": capture_date,
        "synced_at_utc": synced_at_utc,
        "window_days": 3,
        "summary": summary,
        "by_device": [
            {
                "device": r["device"],
                "human_sessions": r["human_sessions"],
                "bot_sessions": r["bot_sessions"],
                "script_error_pct": r["script_error_pct"],
                "quickback_pct": r["quickback_pct"],
                "dead_click_pct": r["dead_click_pct"],
                "error_click_pct": r["error_click_pct"],
                "avg_scroll_depth": r["avg_scroll_depth"],
                "active_time_sec": r["active_time_sec"],
            }
            for r in by_device
        ],
    }
    history_records = [h for h in history_records if h.get("capture_date_utc") != capture_date]
    history_records.append(day_entry)
    history_records.sort(key=lambda x: x.get("capture_date_utc", ""))

    history_payload = {
        "project_id": CLARITY_PROJECT_ID,
        "domain": EXPECTED_HOST,
        "updated_at_utc": synced_at_utc,
        "snapshots": history_records,
    }
    args.history.write_text(json.dumps(history_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n=== CLARITY SNAPSHOT MERGE COMPLETE ===")
    print(f"  Project ID          : {CLARITY_PROJECT_ID} ({EXPECTED_HOST})")
    print(f"  Human / Bot Sessions: {total_human:,} human + {total_bot:,} bot ({summary['bot_share']*100:.1f}% bot)")
    print(f"  Mobile JS Errors    : {summary['mobile_script_error_pct']*100:.2f}% ({total_js_errors:,} total errors)")
    print(f"  Mobile Quickback    : {summary['mobile_quickback_pct']*100:.2f}% | PC: {summary['pc_quickback_pct']*100:.2f}%")
    print(f"  Mobile Dead Clicks  : {summary['mobile_dead_click_pct']*100:.2f}% | Mobile Error Clicks: {summary['mobile_error_click_pct']*100:.2f}%")
    print(f"  Mobile Scroll Depth : {summary['mobile_avg_scroll_depth']*100:.2f}% | Active Time: {summary['mobile_active_time_sec']}s / {summary['mobile_total_time_sec']}s")
    print(f"  Canonical URLs      : {len(canonical_pages)} tracked -> {len(top_pages)} saved to snapshot")
    print(f"  Matched Q4 PDPs     : {matched_q4_pdps} / {len(pdp_q4_list)}")
    print(f"  History Archive     : {args.history} ({len(history_records)} day snapshot(s))")
    return 0


if __name__ == "__main__":
    sys.exit(main())
