from __future__ import annotations

from app.execution.order_manager import OrderManager


def test_calc_quantity_with_fee_and_slippage() -> None:
    qty = OrderManager.calc_quantity(order_budget_krw=100000, price=10000, fee_rate=0.001, slippage_buffer=0.001)
    assert round(qty, 4) == 9.98
