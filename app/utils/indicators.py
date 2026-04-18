from __future__ import annotations

from typing import Iterable


def ema(values: list[float], period: int) -> list[float]:
    if not values:
        return []
    alpha = 2 / (period + 1)
    out = [values[0]]
    for val in values[1:]:
        out.append((val * alpha) + (out[-1] * (1 - alpha)))
    return out


def sma(values: list[float], period: int) -> list[float]:
    out: list[float] = []
    for i in range(len(values)):
        if i + 1 < period:
            out.append(values[i])
        else:
            window = values[i + 1 - period : i + 1]
            out.append(sum(window) / period)
    return out


def rsi(values: list[float], period: int = 14) -> list[float]:
    if len(values) < 2:
        return [50.0 for _ in values]
    gains = [0.0]
    losses = [0.0]
    for i in range(1, len(values)):
        delta = values[i] - values[i - 1]
        gains.append(max(delta, 0.0))
        losses.append(abs(min(delta, 0.0)))
    avg_gain = sma(gains, period)
    avg_loss = sma(losses, period)
    out: list[float] = []
    for g, l in zip(avg_gain, avg_loss):
        if l == 0:
            out.append(100.0)
        else:
            rs = g / l
            out.append(100 - (100 / (1 + rs)))
    return out


def macd(values: list[float], fast: int = 12, slow: int = 26, signal: int = 9) -> tuple[list[float], list[float], list[float]]:
    ema_fast = ema(values, fast)
    ema_slow = ema(values, slow)
    line = [f - s for f, s in zip(ema_fast, ema_slow)]
    signal_line = ema(line, signal)
    hist = [l - s for l, s in zip(line, signal_line)]
    return line, signal_line, hist


def atr_like(highs: Iterable[float], lows: Iterable[float], period: int = 14) -> float:
    ranges = [max(h - l, 0.0) for h, l in zip(highs, lows)]
    if not ranges:
        return 0.0
    if len(ranges) < period:
        return sum(ranges) / len(ranges)
    return sum(ranges[-period:]) / period


def atr(highs: list[float], lows: list[float], closes: list[float], period: int = 14) -> list[float]:
    if not highs or not lows or not closes:
        return []
    tr: list[float] = []
    for i in range(len(closes)):
        if i == 0:
            tr.append(max(highs[i] - lows[i], 0.0))
        else:
            tr.append(
                max(
                    highs[i] - lows[i],
                    abs(highs[i] - closes[i - 1]),
                    abs(lows[i] - closes[i - 1]),
                )
            )
    return sma(tr, period)


def adx(highs: list[float], lows: list[float], closes: list[float], period: int = 14) -> list[float]:
    n = len(closes)
    if n < 3:
        return [0.0 for _ in closes]

    plus_dm = [0.0]
    minus_dm = [0.0]
    tr = [max(highs[0] - lows[0], 0.0)]
    for i in range(1, n):
        up_move = highs[i] - highs[i - 1]
        down_move = lows[i - 1] - lows[i]
        plus_dm.append(up_move if up_move > down_move and up_move > 0 else 0.0)
        minus_dm.append(down_move if down_move > up_move and down_move > 0 else 0.0)
        tr.append(
            max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1]),
            )
        )

    atr_vals = sma(tr, period)
    plus_di: list[float] = []
    minus_di: list[float] = []
    for i in range(n):
        atr_i = atr_vals[i] if i < len(atr_vals) else 0.0
        if atr_i <= 0:
            plus_di.append(0.0)
            minus_di.append(0.0)
            continue
        pdi = 100.0 * (sma(plus_dm, period)[i] / atr_i)
        mdi = 100.0 * (sma(minus_dm, period)[i] / atr_i)
        plus_di.append(pdi)
        minus_di.append(mdi)

    dx: list[float] = []
    for pdi, mdi in zip(plus_di, minus_di):
        denom = pdi + mdi
        if denom <= 0:
            dx.append(0.0)
        else:
            dx.append(100.0 * abs(pdi - mdi) / denom)
    return sma(dx, period)
