from datetime import datetime

import pytest

from util import DEFAULT_ARGS, Medal


class TestMedal:
    def test_bronze_value(self) -> None:
        assert Medal.BRONZE == "Bronze"

    def test_silver_value(self) -> None:
        assert Medal.SILVER == "Silver"

    def test_gold_value(self) -> None:
        assert Medal.GOLD == "Gold"

    def test_members_are_strings(self) -> None:
        for medal in Medal:
            assert isinstance(medal, str)

    def test_list_returns_all_values(self) -> None:
        assert list(Medal) == ["Bronze", "Silver", "Gold"]

    def test_len(self) -> None:
        assert len(Medal) == 3

    @pytest.mark.parametrize("value", ["Bronze", "Silver", "Gold"])
    def test_valid_values_belong_to_enum(self, value: str) -> None:
        assert value in {m.value for m in Medal}

    def test_invalid_value_not_in_enum(self) -> None:
        assert "Platinum" not in {m.value for m in Medal}


class TestDefaultArgs:
    def test_has_owner(self) -> None:
        assert "owner" in DEFAULT_ARGS

    def test_owner_is_airflow(self) -> None:
        assert DEFAULT_ARGS["owner"] == "airflow"

    def test_has_start_date(self) -> None:
        assert "start_date" in DEFAULT_ARGS

    def test_start_date_is_datetime(self) -> None:
        assert isinstance(DEFAULT_ARGS["start_date"], datetime)

    def test_start_date_value(self) -> None:
        assert DEFAULT_ARGS["start_date"] == datetime(2024, 8, 4, 0, 0)
