from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

from util import Medal


class TestGetAntientOlympicDiscipline:
    VALID = {"Discus Throw", "Long Jump", "Javelin Throw"}

    def test_returns_valid_discipline(self, dag2: ModuleType) -> None:
        assert dag2.get_antient_olympic_discipline() in self.VALID

    def test_returns_string(self, dag2: ModuleType) -> None:
        assert isinstance(dag2.get_antient_olympic_discipline(), str)

    def test_always_returns_valid(self, dag2: ModuleType) -> None:
        for _ in range(20):
            assert dag2.get_antient_olympic_discipline() in self.VALID


class TestGetAntientOlympicsChampionName:
    VALID = {"Patroclos", "Achilles", "Sosios", "Phoebos"}

    def test_returns_valid_name(self, dag2: ModuleType) -> None:
        assert dag2.get_antient_olympics_champion_name() in self.VALID

    def test_returns_string(self, dag2: ModuleType) -> None:
        assert isinstance(dag2.get_antient_olympics_champion_name(), str)

    def test_always_returns_valid(self, dag2: ModuleType) -> None:
        for _ in range(20):
            assert dag2.get_antient_olympics_champion_name() in self.VALID


class TestGetMedal:
    def test_returns_valid_medal(self, dag2: ModuleType) -> None:
        assert dag2.get_medal() in list(Medal)

    def test_returns_string(self, dag2: ModuleType) -> None:
        assert isinstance(dag2.get_medal(), str)

    def test_always_returns_valid(self, dag2: ModuleType) -> None:
        for _ in range(20):
            assert dag2.get_medal() in list(Medal)


class TestPushMedal:
    def _make_ti(
        self,
        champion: str | None = "Achilles",
        sport: str | None = "Long Jump",
        medal: str | None = "Gold",
    ) -> MagicMock:
        ti = MagicMock()
        ti.xcom_pull.side_effect = lambda task_ids=None: {
            "get_antient_olympics_champion_name": champion,
            "get_antient_olympic_discipline": sport,
            "get_medal": medal,
        }.get(task_ids)
        return ti

    def test_raises_when_champion_is_none(self, dag2: ModuleType) -> None:
        ti = self._make_ti(champion=None)
        with pytest.raises(ValueError, match="Champion name"):
            dag2.push_medal(ti)

    def test_raises_when_sport_is_none(self, dag2: ModuleType) -> None:
        ti = self._make_ti(sport=None)
        with pytest.raises(ValueError, match="Sport"):
            dag2.push_medal(ti)

    def test_raises_when_medal_is_none(self, dag2: ModuleType) -> None:
        ti = self._make_ti(medal=None)
        with pytest.raises(ValueError, match="Medal"):
            dag2.push_medal(ti)

    def test_inserts_when_no_record_exists(self, dag2: ModuleType) -> None:
        ti = self._make_ti()
        mock_hook = MagicMock()
        mock_hook.get_records.return_value = []

        with patch.object(dag2, "MySqlHook", return_value=mock_hook):
            dag2.push_medal(ti)

        mock_hook.run.assert_called_once()
        assert "INSERT" in mock_hook.run.call_args[0][0]

    def test_updates_when_record_exists(self, dag2: ModuleType) -> None:
        ti = self._make_ti()
        mock_hook = MagicMock()
        mock_hook.get_records.return_value = [(1,)]

        with patch.object(dag2, "MySqlHook", return_value=mock_hook):
            dag2.push_medal(ti)

        mock_hook.run.assert_called_once()
        assert "UPDATE" in mock_hook.run.call_args[0][0]

    def test_update_increments_count(self, dag2: ModuleType) -> None:
        ti = self._make_ti()
        mock_hook = MagicMock()
        mock_hook.get_records.return_value = [(1,)]

        with patch.object(dag2, "MySqlHook", return_value=mock_hook):
            dag2.push_medal(ti)

        assert "count = count + 1" in mock_hook.run.call_args[0][0]

    def test_select_uses_all_three_fields(self, dag2: ModuleType) -> None:
        ti = self._make_ti()
        mock_hook = MagicMock()
        mock_hook.get_records.return_value = []

        with patch.object(dag2, "MySqlHook", return_value=mock_hook):
            dag2.push_medal(ti)

        select_sql = mock_hook.get_records.call_args[0][0]
        assert "champion_name" in select_sql
        assert "sport" in select_sql
        assert "medal_type" in select_sql
