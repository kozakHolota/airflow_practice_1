from types import ModuleType

import pytest


class TestWorkingWithMysqlDag:
    DAG_ID = "working_with_mysql_db"

    def test_dag_loaded(self, dagbag: ModuleType) -> None:
        assert self.DAG_ID in dagbag.dags

    def test_no_import_errors(self, dagbag: ModuleType) -> None:
        assert dagbag.import_errors == {}

    def test_task_count(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert len(dag.tasks) == 2

    def test_task_ids(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert set(dag.task_ids) == {"create_schema", "create_table"}

    def test_dependency_create_schema_before_table(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        create_table = dag.get_task("create_table")
        assert "create_schema" in {t.task_id for t in create_table.upstream_list}


class TestPickMedalDag:
    DAG_ID = "pick_medal_dag"

    def test_dag_loaded(self, dagbag: ModuleType) -> None:
        assert self.DAG_ID in dagbag.dags

    def test_task_count(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert len(dag.tasks) == 4

    def test_task_ids(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert set(dag.task_ids) == {
            "get_antient_olympic_discipline",
            "get_antient_olympics_champion_name",
            "get_medal",
            "push_medal",
        }

    def test_push_medal_is_downstream_of_all(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        push_medal = dag.get_task("push_medal")
        upstream_ids = {t.task_id for t in push_medal.upstream_list}
        assert upstream_ids == {
            "get_antient_olympic_discipline",
            "get_antient_olympics_champion_name",
            "get_medal",
        }


class TestPickMedalTaskDag:
    DAG_ID = "pick_medal_task_dag"

    def test_dag_loaded(self, dagbag: ModuleType) -> None:
        assert self.DAG_ID in dagbag.dags

    def test_task_count(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert len(dag.tasks) == 7

    def test_task_ids(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert set(dag.task_ids) == {
            "get_medal",
            "branch_medal_count",
            "count_bronze_medals",
            "count_silver_medals",
            "count_gold_medals",
            "conditional_success",
            "conditional_delay",
        }

    def test_branch_is_downstream_of_get_medal(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        branch = dag.get_task("branch_medal_count")
        assert "get_medal" in {t.task_id for t in branch.upstream_list}

    def test_count_tasks_are_downstream_of_branch(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        for task_id in ["count_bronze_medals", "count_silver_medals", "count_gold_medals"]:
            task = dag.get_task(task_id)
            assert "branch_medal_count" in {t.task_id for t in task.upstream_list}

    def test_conditional_success_is_last_before_delay(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        delay = dag.get_task("conditional_delay")
        assert "conditional_success" in {t.task_id for t in delay.upstream_list}


class TestCheckForCorrectnessDag:
    DAG_ID = "check_for_correctness_dag"

    def test_dag_loaded(self, dagbag: ModuleType) -> None:
        assert self.DAG_ID in dagbag.dags

    def test_task_count(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert len(dag.tasks) == 1

    def test_sensor_task_exists(self, dagbag: ModuleType) -> None:
        dag = dagbag.get_dag(self.DAG_ID)
        assert "check_freshness" in dag.task_ids
