from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime
from pathlib import Path
from statistics import mean
from typing import Any


EXPERIMENTS = ["baseline", "B1", "B2", "B3"]


def _load_summary(path: Path) -> dict[str, str]:
    d: dict[str, str] = {}
    with path.open(encoding="utf-8") as f:
        r = csv.reader(f)
        next(r, None)
        for k, v in r:
            d[k] = v
    return d


def _j(d: dict[str, str], key: str) -> dict[str, Any]:
    try:
        return json.loads(d.get(key, "{}"))
    except Exception:
        return {}


def _parse_kv_reason(reason: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for token in reason.split(";"):
        if "=" not in token:
            continue
        k, v = token.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def _extract_trade_level_rows(exp_root: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for mdir in sorted([p for p in exp_root.iterdir() if p.is_dir()]):
        tf = mdir / f"{mdir.name}_replay_trades.csv"
        if not tf.exists():
            continue
        events = list(csv.DictReader(tf.open(encoding="utf-8")))
        cur_buy: dict[str, str] | None = None
        cur_tp1_hit = False
        for e in events:
            event = e.get("event", "")
            if event == "BUY":
                cur_buy = e
                cur_tp1_hit = False
                continue
            if event == "SELL_PARTIAL" and cur_buy is not None:
                cur_tp1_hit = True
                continue
            if event != "SELL" or cur_buy is None:
                continue
            br = _parse_kv_reason(cur_buy.get("reasons", ""))
            sr = _parse_kv_reason(e.get("reasons", ""))
            signal_id = br.get("signal_id", sr.get("signal_id", ""))
            setup_type = br.get("setup_type", "")
            regime = ""
            liquidity_class = br.get("liquidity_class", "")
            if "entry_mode" in br:
                regime = br.get("entry_mode", "")
            exit_reason = e.get("reasons", "").split(";")[0]
            hold_bars = 0.0
            try:
                hold_bars = max(
                    0.0,
                    (datetime.fromisoformat(e.get("ts", "")) - datetime.fromisoformat(cur_buy.get("ts", ""))).total_seconds()
                    / 300.0,
                )
            except Exception:
                hold_bars = 0.0
            rows.append(
                {
                    "signal_id": signal_id,
                    "entry_ts": cur_buy.get("ts", ""),
                    "market": mdir.name.replace("_", "-"),
                    "regime": regime,
                    "liquidity_class": liquidity_class,
                    "setup_type": setup_type,
                    "entry_price": float(cur_buy.get("price", 0.0)),
                    "actual_exit_reason": exit_reason,
                    "tp1_hit": int(cur_tp1_hit),
                    "actual_hold_bars": hold_bars,
                    "actual_pnl": float(e.get("equity_after", 0.0)) - float(cur_buy.get("equity_after", 0.0)),
                }
            )
            cur_buy = None
            cur_tp1_hit = False
    return rows


def summarize_experiment(exp_name: str, root: Path) -> dict[str, Any]:
    total_trades = 0
    weighted_win = 0.0
    weighted_pf = 0.0
    pf_w = 0
    total_return_pct = 0.0
    avg_pnl_num = 0.0
    l2_pnl = 0.0
    l3_pnl = 0.0
    l3_metrics_list: list[dict[str, Any]] = []

    trade_rows = _extract_trade_level_rows(root)
    for mdir in sorted([p for p in root.iterdir() if p.is_dir()]):
        sf = mdir / f"{mdir.name}_replay_summary.csv"
        if not sf.exists():
            continue
        d = _load_summary(sf)
        t = int(float(d.get("trades", 0)))
        total_trades += t
        weighted_win += float(d.get("win_rate", 0.0)) * t
        pf = float(d.get("profit_factor", 0.0))
        if t > 0:
            weighted_pf += pf * t
            pf_w += t
        total_return_pct += float(d.get("total_return_pct", 0.0))
        avg_pnl_num += float(d.get("expectancy", 0.0)) * t
        pnl_liq = _j(d, "pnl_by_liquidity_class")
        l2_pnl += float(pnl_liq.get("L2", 0.0))
        l3_pnl += float(pnl_liq.get("L3", 0.0))
        l3_metrics_list.append(_j(d, "l3_cautious_sweep_metrics"))

    merged = {
        "trade_count": 0.0,
        "tp1_hit_num": 0.0,
        "avg_MFE": [],
        "avg_MAE": [],
        "avg_hold": [],
        "decay_partial_count": 0.0,
        "decay_full_count": 0.0,
        "tp1_then_be_count": 0.0,
        "tp2_reached_count": 0.0,
        "fail_fast_count": 0.0,
        "structure_exit_count": 0.0,
        "time_cut_count": 0.0,
        "trailing_exit_count": 0.0,
        "post_tp1_time_exit_count": 0.0,
        "avg_post_tp1_pnl": [],
        "avg_runner_pnl": [],
    }
    for m in l3_metrics_list:
        c = float(m.get("trade_count", 0.0))
        merged["trade_count"] += c
        merged["tp1_hit_num"] += float(m.get("tp1_hit_rate", 0.0)) * c
        if c > 0:
            merged["avg_MFE"] += [float(m.get("avg_MFE", 0.0))] * int(c)
            merged["avg_MAE"] += [float(m.get("avg_MAE", 0.0))] * int(c)
            merged["avg_hold"] += [float(m.get("avg_hold_bars", 0.0))] * int(c)
        merged["decay_partial_count"] += float(m.get("decay_partial_count", 0.0))
        merged["decay_full_count"] += float(m.get("decay_full_count", 0.0))
        merged["tp1_then_be_count"] += float(m.get("tp1_then_be_count", 0.0))
        merged["tp2_reached_count"] += float(m.get("tp2_reached_count", 0.0))
        merged["fail_fast_count"] += float(m.get("fail_fast_count", 0.0))
        merged["structure_exit_count"] += float(m.get("structure_exit_count", 0.0))
        merged["time_cut_count"] += float(m.get("time_cut_count", 0.0))
        merged["trailing_exit_count"] += float(m.get("trailing_exit_count", 0.0))
        merged["post_tp1_time_exit_count"] += float(m.get("post_tp1_time_exit_count", 0.0))
        ap = float(m.get("avg_post_tp1_pnl", 0.0))
        ar = float(m.get("avg_runner_pnl", 0.0))
        if ap != 0.0:
            merged["avg_post_tp1_pnl"].append(ap)
        if ar != 0.0:
            merged["avg_runner_pnl"].append(ar)

    gross_profit = sum(float(r.get("actual_pnl", 0.0)) for r in trade_rows if float(r.get("actual_pnl", 0.0)) > 0)
    gross_loss = abs(sum(float(r.get("actual_pnl", 0.0)) for r in trade_rows if float(r.get("actual_pnl", 0.0)) < 0))
    tp1_rows = [r for r in trade_rows if int(r.get("tp1_hit", 0)) == 1]
    tp1_negative_ratio = (
        sum(1 for r in tp1_rows if float(r.get("actual_pnl", 0.0)) < 0) / max(1, len(tp1_rows))
    )
    largest_loss = 0.0
    if trade_rows:
        largest_loss = max(abs(min(float(r.get("actual_pnl", 0.0)), 0.0)) for r in trade_rows)
    largest_loss_share = largest_loss / max(1e-9, gross_loss) if gross_loss > 0 else 0.0

    return {
        "experiment": exp_name,
        "root": str(root),
        "trades": total_trades,
        "win_rate": weighted_win / max(1, total_trades),
        "PF": weighted_pf / max(1, pf_w),
        "total_return_pct": total_return_pct,
        "avg_pnl_per_trade": avg_pnl_num / max(1, total_trades),
        "tp1_hit_rate": merged["tp1_hit_num"] / max(1, merged["trade_count"]),
        "avg_hold_bars": mean(merged["avg_hold"]) if merged["avg_hold"] else 0.0,
        "max_adverse_excursion": max(merged["avg_MAE"]) if merged["avg_MAE"] else 0.0,
        "L3_pnl": l3_pnl,
        "L2_pnl": l2_pnl,
        "l3_trade_count": merged["trade_count"],
        "l3_avg_MFE": mean(merged["avg_MFE"]) if merged["avg_MFE"] else 0.0,
        "l3_avg_MAE": mean(merged["avg_MAE"]) if merged["avg_MAE"] else 0.0,
        "l3_avg_hold_bars": mean(merged["avg_hold"]) if merged["avg_hold"] else 0.0,
        "l3_decay_partial_count": merged["decay_partial_count"],
        "l3_decay_full_count": merged["decay_full_count"],
        "l3_tp1_then_be_count": merged["tp1_then_be_count"],
        "l3_tp2_reached_count": merged["tp2_reached_count"],
        "l3_fail_fast_count": merged["fail_fast_count"],
        "l3_structure_exit_count": merged["structure_exit_count"],
        "l3_time_cut_count": merged["time_cut_count"],
        "l3_trailing_exit_count": merged["trailing_exit_count"],
        "post_tp1_time_exit_count": merged["post_tp1_time_exit_count"],
        "l3_avg_post_tp1_pnl": mean(merged["avg_post_tp1_pnl"]) if merged["avg_post_tp1_pnl"] else 0.0,
        "l3_avg_runner_pnl": mean(merged["avg_runner_pnl"]) if merged["avg_runner_pnl"] else 0.0,
        "tp1_then_final_negative_ratio": tp1_negative_ratio,
        "gross_profit": gross_profit,
        "gross_loss": gross_loss,
        "largest_loss_trade_share": largest_loss_share,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize baseline/B1/B2/B3 experiment outputs.")
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--b1", required=True)
    parser.add_argument("--b2", required=True)
    parser.add_argument("--b3", required=True)
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args()

    roots = {
        "baseline": Path(args.baseline),
        "B1": Path(args.b1),
        "B2": Path(args.b2),
        "B3": Path(args.b3),
    }
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    stats = {k: summarize_experiment(k, v) for k, v in roots.items()}
    cols = list(stats["baseline"].keys())

    for k in EXPERIMENTS:
        with (out / f"experiment_{k}_summary.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerow(stats[k])

    with (out / "l3_cautious_sweep_exit_compare.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for k in EXPERIMENTS:
            w.writerow(stats[k])

    # matched-trade compare
    trade_by_exp: dict[str, dict[str, dict[str, Any]]] = {}
    for k, root in roots.items():
        rows = _extract_trade_level_rows(root)
        trade_by_exp[k] = {str(r.get("signal_id", "")): r for r in rows if str(r.get("signal_id", ""))}
    all_signal_ids = sorted(set().union(*[set(v.keys()) for v in trade_by_exp.values()]))
    matched_cols = [
        "signal_id",
        "market",
        "entry_ts",
        "regime",
        "liquidity_class",
        "setup_type",
        "entry_price",
        "baseline_pnl",
        "B1_pnl",
        "B2_pnl",
        "B3_pnl",
        "baseline_exit_reason",
        "B1_exit_reason",
        "B2_exit_reason",
        "B3_exit_reason",
    ]
    with (out / "matched_trade_compare.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=matched_cols)
        w.writeheader()
        for sid in all_signal_ids:
            row = {c: "" for c in matched_cols}
            row["signal_id"] = sid
            ref = (
                trade_by_exp["baseline"].get(sid)
                or trade_by_exp["B1"].get(sid)
                or trade_by_exp["B2"].get(sid)
                or trade_by_exp["B3"].get(sid)
                or {}
            )
            row["market"] = ref.get("market", "")
            row["entry_ts"] = ref.get("entry_ts", "")
            row["regime"] = ref.get("regime", "")
            row["liquidity_class"] = ref.get("liquidity_class", "")
            row["setup_type"] = ref.get("setup_type", "")
            row["entry_price"] = ref.get("entry_price", "")
            for k in EXPERIMENTS:
                tr = trade_by_exp[k].get(sid, {})
                row[f"{k}_pnl"] = tr.get("actual_pnl", "")
                row[f"{k}_exit_reason"] = tr.get("actual_exit_reason", "")
            w.writerow(row)

    # Same-signal matched pnl delta (vs baseline)
    matched_rows = list(csv.DictReader((out / "matched_trade_compare.csv").open(encoding="utf-8")))
    for e in ["B1", "B2", "B3"]:
        deltas = []
        for r in matched_rows:
            try:
                bp = float(r.get("baseline_pnl", ""))
                ep = float(r.get(f"{e}_pnl", ""))
            except Exception:
                continue
            deltas.append(ep - bp)
        stats[e]["same_signal_matched_pnl_delta"] = mean(deltas) if deltas else 0.0
    stats["baseline"]["same_signal_matched_pnl_delta"] = 0.0

    lines: list[str] = []
    lines.append("L3+cautious+sweep_reclaim B-family exit report")
    lines.append("")
    for k in EXPERIMENTS:
        s = stats[k]
        lines.append(
            f"{k}: trades={s['trades']} PF={s['PF']:.4f} return={s['total_return_pct']:.6f} "
            f"avg_pnl/trade={s['avg_pnl_per_trade']:.2f} tp1_hit_rate={s['tp1_hit_rate']:.4f} "
            f"L3_pnl={s['L3_pnl']:.2f} L2_pnl={s['L2_pnl']:.2f}"
        )
    lines.append("")
    lines.append(
        f"TP1 0.20R effectiveness(B1/B2/B3): avg_tp1_hit_rate="
        f"{mean([stats['B1']['tp1_hit_rate'], stats['B2']['tp1_hit_rate'], stats['B3']['tp1_hit_rate']]):.4f}"
    )
    full_like = stats["B1"]["avg_pnl_per_trade"]
    tighten_like = stats["B2"]["avg_pnl_per_trade"]
    lines.append(f"3-bars tighten(B2) vs baseline B1: B2={tighten_like:.2f} vs B1={full_like:.2f}")
    winner = max(["B1", "B2", "B3"], key=lambda x: stats[x]["avg_pnl_per_trade"])
    lines.append(f"Most promising B' variant by avg_pnl/trade: {winner}")
    lines.append("")
    for k in EXPERIMENTS:
        s = stats[k]
        lines.append(
            f"{k}_extra: tp1_then_final_negative_ratio={s.get('tp1_then_final_negative_ratio',0):.4f} "
            f"gross_profit={s.get('gross_profit',0):.2f} gross_loss={s.get('gross_loss',0):.2f} "
            f"largest_loss_trade_share={s.get('largest_loss_trade_share',0):.4f} "
            f"same_signal_matched_pnl_delta={s.get('same_signal_matched_pnl_delta',0):.2f}"
        )
    (out / "l3_cautious_sweep_exit_report.txt").write_text("\n".join(lines), encoding="utf-8")

    print(out)


if __name__ == "__main__":
    main()
