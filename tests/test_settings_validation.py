from __future__ import annotations

import pytest

from app.config.settings import Settings, validate_settings


def test_validate_settings_live_requires_keys() -> None:
    settings = Settings(mode="live", live_confirm=True, live_phrase_input="I_UNDERSTAND_LIVE_TRADING_RISK")
    with pytest.raises(ValueError):
        validate_settings(settings)


def test_validate_settings_live_requires_confirmation() -> None:
    settings = Settings(
        mode="live",
        upbit_access_key="ak",
        upbit_secret_key="sk",
        live_confirm=False,
        live_phrase_input="wrong",
    )
    with pytest.raises(ValueError):
        validate_settings(settings)

