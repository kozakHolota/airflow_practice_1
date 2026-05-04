from types import ModuleType
from unittest.mock import MagicMock, call, patch

import pytest

from util import Medal


class TestGetMedal:
    def test_returns_valid_medal(self, dag3: ModuleType) -> None:
        assert dag3.get_medal() in list(Medal)

    def test_returns_string(self, dag3: ModuleType) -> None:
        assert isinstance(dag3.get_medal(), str)

    def test_always_returns_valid(self, dag3: ModuleType) -> None:
        for _ in range(20):
            assert dag3.get_medal() in list(Medal)


class TestCountConditional:
    @pytest.mark.parametrize(
        ("medal", "expected_task_id"),
        [
            ("Bronze", "count_bronze_medals"),
            ("Silver", "count_silver_medals"),
            ("Gold", "count_gold_medals"),
        ],
    )
    def test_returns_correct_task_id(
        self, dag3: ModuleType, medal: str, expected_task_id: str
    ) -> None:
        ti = MagicMock()
        ti.xcom_pull.return_value = medal
        assert dag3.count_conditional(ti) == expected_task_id

    def test_pulls_from_get_medal_task(self, dag3: ModuleType) -> None:
        ti = MagicMock()
        ti.xcom_pull.return_value = "Gold"
        dag3.count_conditional(ti)
        ti.xcom_pull.assert_called_once_with(task_ids="get_medal")


class TestConditionalSuccess:
    def _make_ti(self, medal: str = "Gold", count_result: list = [(1,)]) -> MagicMock:
        ti = MagicMock()

        count_map = {
            "count_bronze_medals": None,
            "count_silver_medals": None,
            "count_gold_medals": None,
            "get_medal": medal,
        }
        if medal == "Bronze":
            count_map["count_bronze_medals"] = count_result
        elif medal == "Silver":
            count_map["count_silver_medals"] = count_result
        else:
            count_map["count_gold_medals"] = count_result

        ti.xcom_pull.side_effect = lambda task_ids=None: count_map.get(task_ids)
        return ti

    def test_sets_dag_run_state_to_success(self, dag3: ModuleType) -> None:
        ti = self._make_ti()
        dag_run = MagicMock()

        dag3.conditional_success(ti, dag_run)

        dag_run.set_state.assert_called_once_with("success")

    def test_always_sets_state_regardless_of_count(self, dag3: ModuleType) -> None:
        ti = self._make_ti(count_result=[(0,)])
        dag_run = MagicMock()

        dag3.conditional_success(ti, dag_run)

        dag_run.set_state.assert_called_once()

    @pytest.mark.parametrize("medal", ["Bronze", "Silver", "Gold"])
    def test_finds_result_for_each_medal(self, dag3: ModuleType, medal: str) -> None:
        ti = self._make_ti(medal=medal, count_result=[(5,)])
        dag_run = MagicMock()

        dag3.conditional_success(ti, dag_run)

        dag_run.set_state.assert_called_once_with("success")


class TestConditionalDelay:
    def test_sleeps_when_state_is_success(self, dag3: ModuleType) -> None:
        dag_run = MagicMock()
        dag_run.state = "success"

        with patch("time.sleep") as mock_sleep, patch("random.randint", return_value=15):
            dag3.conditional_delay(dag_run)

        mock_sleep.assert_called_once_with(15)

    def test_does_not_sleep_when_state_is_not_success(self, dag3: ModuleType) -> None:
        dag_run = MagicMock()
        dag_run.state = "running"

        with patch("time.sleep") as mock_sleep:
            dag3.conditional_delay(dag_run)

        mock_sleep.assert_not_called()

    def test_delay_is_within_bounds(self, dag3: ModuleType) -> None:
        dag_run = MagicMock()
        dag_run.state = "success"
        observed: list[int] = []

        def capture_sleep(seconds: int) -> None:
            observed.append(seconds)

        with patch("time.sleep", side_effect=capture_sleep):
            for _ in range(50):
                dag3.conditional_delay(dag_run)

        assert all(1 <= s <= 38 for s in observed)
