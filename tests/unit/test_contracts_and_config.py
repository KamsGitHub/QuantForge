from __future__ import annotations

from datetime import date

import pytest
from pydantic import ValidationError

from quantforge.config import Settings
from quantforge.data_contracts.bars import (
    BRONZE_BAR_SCHEMA,
    LANDING_BAR_SCHEMA,
    BarRequest,
    LandingBarRecord,
)
from tests.helpers import make_record


class TestBarRequest:
    def test_symbols_are_normalised(self) -> None:
        req = BarRequest(
            symbols=(" spy ", "brk-b", "^gspc"), start=date(2024, 1, 1), end=date(2024, 2, 1)
        )
        assert req.symbols == ("SPY", "BRK-B", "^GSPC")

    @pytest.mark.parametrize("bad", ["", "A B", "AAPL;DROP", "x" * 25])
    def test_invalid_symbols_rejected(self, bad: str) -> None:
        with pytest.raises(ValidationError):
            BarRequest(symbols=(bad,), start=date(2024, 1, 1), end=date(2024, 2, 1))

    def test_interval_is_half_open_and_non_empty(self) -> None:
        with pytest.raises(ValidationError, match="end must be after start"):
            BarRequest(symbols=("SPY",), start=date(2024, 1, 1), end=date(2024, 1, 1))

    def test_duplicate_symbols_rejected_after_normalisation(self) -> None:
        with pytest.raises(ValidationError, match="duplicate"):
            BarRequest(symbols=("spy", "SPY"), start=date(2024, 1, 1), end=date(2024, 2, 1))


class TestLandingRecord:
    def test_nan_is_rejected_not_serialised(self) -> None:
        with pytest.raises(ValidationError):
            make_record(close=float("nan"))

    def test_inf_is_rejected(self) -> None:
        with pytest.raises(ValidationError):
            make_record(volume=float("inf"))

    def test_none_prices_are_allowed_and_left_for_silver_to_quarantine(self) -> None:
        assert make_record(close=None).close is None

    def test_spark_landing_schema_matches_pydantic_contract(self) -> None:
        assert set(LANDING_BAR_SCHEMA.fieldNames()) == set(LandingBarRecord.model_fields)

    def test_bronze_schema_extends_landing_schema(self) -> None:
        assert BRONZE_BAR_SCHEMA.fieldNames()[: len(LANDING_BAR_SCHEMA.fields)] == (
            LANDING_BAR_SCHEMA.fieldNames()
        )


class TestSettings:
    def test_empty_env_values_mean_unset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("QF_ALPACA_API_KEY_ID", "")
        assert Settings(_env_file=None).alpaca_api_key_id is None  # type: ignore[call-arg]

    def test_secrets_are_not_rendered(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("QF_ALPACA_API_SECRET_KEY", "super-secret-value")
        settings = Settings(_env_file=None)  # type: ignore[call-arg]
        assert "super-secret-value" not in repr(settings)
        assert settings.alpaca_api_secret_key is not None
        assert settings.alpaca_api_secret_key.get_secret_value() == "super-secret-value"
