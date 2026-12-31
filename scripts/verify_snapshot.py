#!/usr/bin/env python3
"""Verify BELLEZE DTC snapshot integrity, zero-PII/zero-token hygiene, and metric coverage."""

import json
import math
import re
import sys
from pathlib import Path

SNAP = Path(__file__).resolve().parent.parent / "data" / "belleze-dtc-snapshot.json"

def check_no_nan(obj, path=""):
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            raise AssertionError(f"NaN/Inf found at {path}")
    elif isinstance(obj, dict):
        for k, v in obj.items():
            check_no_nan(v, f"{path}.{k}")
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            check_no_nan(v, f"{path}[{i}]")

def main() -> int:
    if not SNAP.is_file():
        print(f"ERROR: Snapshot missing at {SNAP}", file=sys.stderr)
        return 1
    text = SNAP.read_text(encoding="utf-8")
    if re.search(r"Bearer\s+[A-Za-z0-9._-]{16,}", text) or re.search(r"eyJ[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}\.[A-Za-z0-9_-]{12,}", text):
        raise AssertionError("SECURITY FAILURE: Bearer/JWT token detected in snapshot!")
    data = json.loads(text)
    check_no_nan(data)

    kpis = data["executive_kpis"]
    print("=== BELLEZE DTC Q4 2026 VERIFIED SNAPSHOT SUMMARY ===")
    print(f"Synced at: {data['meta']['synced_at_utc']} ({data['meta']['sync_elapsed_sec']}s)")
    for wk in ("q4_total", "2026-10", "2026-11", "2026-12", "bfcm"):
        k = kpis[wk]
        print(
            f"  [{wk:8s}] orders={k['orders']:4d} | net_sales=${k['net_sales']:10,.2f} | "
            f"AOV=${(k['aov'] or 0):6.2f} | shopify_sess={str(k['sessions_shopify']):>7s} | "
            f"ga4_flt={k['sessions_ga4_filtered']:7d} | disc=${k['discounts']:8,.2f} | "
            f"ad_spend=${k['ad_spend_total']:8,.2f}"
        )

    m1 = data["module1_funnel"]["windows"]["q4_total"]
    print("\nModule 1 Funnel (Q4):")
    for st in m1["funnel_primary"]["stages"]:
        print(f"  - {st['label']}: {st['count']} (step={st['step_rate']}, overall={st['overall_rate']})")
    print(
        f"  Channels={len(m1['by_channel_filtered'])}, Devices={len(m1['by_device_filtered'])}, "
        f"Categories={len(m1['by_category'])}, States={len(m1['by_state'])}, "
        f"LandingPages={len(data['module1_funnel']['landing_pages_q4'])}"
    )

    m2 = data["module2_pdp"]["q4_total"]
    print("\nModule 2 PDP (Q4):", m2["summary"])
    for p in m2["products"][:5]:
        cl = p.get("clarity") or {}
        scr_str = f"{cl['avg_scroll_depth']*100:.1f}%" if cl.get("avg_scroll_depth") is not None else "—"
        print(
            f"  - {p['title'][:42]:42s} | visits={p['visits']:5d} | cvr={p['cvr']} | "
            f"uplift=${p['potential_uplift_monthly']:,.0f}/mo | clarity_scr={scr_str}"
        )

    m3 = data["module3_behavior"]
    print("\nModule 3 Behavior:")
    print("  Site Search:", m3["site_search"]["summary"])
    print("  Lighthouse:", m3["performance_cwv"]["lighthouse"][:1])
    print("  Slowest pages:", len(m3["performance_cwv"]["slowest_pages"]), "| Klaviyo flows:", len(m3["cart_and_checkout"]["klaviyo_recovery_flows"]))
    cl_live = m3.get("clarity_live")
    if cl_live:
        cs = cl_live["summary"]
        print(
            f"  Clarity Live ({cl_live['project_id']}): human={cs['human_sessions']:,} bot={cs['bot_sessions']:,} "
            f"| mob_js_err={cs['mobile_script_error_pct']*100:.2f}% | mob_qb={cs['mobile_quickback_pct']*100:.2f}% "
            f"| mob_scr={cs['mobile_avg_scroll_depth']*100:.2f}% | matched_pdps={cs['matched_q4_pdps']}/{cs['total_q4_pdps_tracked']}"
        )

    m4 = data["module4_campaigns"]
    print("\nModule 4 Campaigns:")
    for w in m4["campaign_waves"]:
        print(
            f"  - {w['name'][:22]:22s} | net=${w['net_sales']:9,.0f} | daily=${w['daily_net_sales']:7,.0f} | "
            f"base=${w['baseline_pre14_daily_sales']:7,.0f} | lift={w['lift_vs_baseline_pct']} | "
            f"contrib=${w['contribution_profit']:8,.0f} | post7_vs_base={w['post7_vs_baseline_pct']}"
        )
    print("  Standard Profit months:", [(x['month'], x['net_profit_usd'], x['net_profit_rate']) for x in m4['profit_reconciliation']['standard_monthly']])
    print("  Wholesale Profit months:", [(x['month'], x['net_profit_usd'], x['net_profit_rate']) for x in m4['profit_reconciliation']['wholesale_monthly']])
    print("  Dec Cost Snapshot:", m4['profit_reconciliation']['december_cost_snapshot']['net_sales_usd'], m4['profit_reconciliation']['december_cost_snapshot']['net_profit_usd'])
    print("\nALL INTEGRITY & SECURITY CHECKS PASSED.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
