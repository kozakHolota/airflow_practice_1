import importlib
import importlib.util
import os
import sys
import types
from typing import Any

import pytest

DAGS_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "dags"))

os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
os.environ.setdefault("AIRFLOW_HOME", "/tmp/airflow_test")
os.environ.setdefault(
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
    "sqlite:////tmp/airflow_test/airflow.db",
)

if DAGS_PATH not in sys.path:
    sys.path.insert(0, DAGS_PATH)


def _module_available(name: str) -> bool:
    if name in sys.modules:
        return True
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ModuleNotFoundError, ValueError):
        return False


def _make_stub_module(name: str, **attrs: Any) -> types.ModuleType:
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    sys.modules[name] = module
    return module


def _resolve_base_operator() -> type:
    try:
        from airflow.sdk import BaseOperator  # type: ignore[attr-defined]
        return BaseOperator
    except ImportError:
        from airflow.models.baseoperator import BaseOperator  # type: ignore[no-redef]
        return BaseOperator


def _resolve_base_sensor_operator() -> type:
    try:
        from airflow.sdk import BaseSensorOperator  # type: ignore[attr-defined]
        return BaseSensorOperator
    except ImportError:
        pass
    try:
        from airflow.sensors.base import BaseSensorOperator  # type: ignore[no-redef]
        return BaseSensorOperator
    except ImportError:
        return _resolve_base_operator()


def _install_mysql_provider_stubs() -> None:
    base_operator = _resolve_base_operator()

    class MySqlOperator(base_operator):  # type: ignore[misc, valid-type]
        def __init__(
            self,
            *,
            mysql_conn_id: str | None = None,
            sql: Any = None,
            parameters: Any = None,
            **kwargs: Any,
        ) -> None:
            super().__init__(**kwargs)
            self.mysql_conn_id = mysql_conn_id
            self.sql = sql
            self.parameters = parameters

        def execute(self, context: Any) -> None:
            return None

    class MySqlHook:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.args = args
            self.kwargs = kwargs

    _make_stub_module("airflow.providers.mysql")
    _make_stub_module("airflow.providers.mysql.operators")
    _make_stub_module(
        "airflow.providers.mysql.operators.mysql", MySqlOperator=MySqlOperator
    )
    _make_stub_module("airflow.providers.mysql.hooks")
    _make_stub_module("airflow.providers.mysql.hooks.mysql", MySqlHook=MySqlHook)


def _install_common_sql_provider_stubs() -> None:
    base_sensor = _resolve_base_sensor_operator()

    class SqlSensor(base_sensor):  # type: ignore[misc, valid-type]
        def __init__(
            self,
            *,
            conn_id: str | None = None,
            sql: Any = None,
            **kwargs: Any,
        ) -> None:
            super().__init__(**kwargs)
            self.conn_id = conn_id
            self.sql = sql

        def poke(self, context: Any) -> bool:
            return True

    _make_stub_module("airflow.providers.common.sql")
    _make_stub_module("airflow.providers.common.sql.sensors")
    _make_stub_module(
        "airflow.providers.common.sql.sensors.sql", SqlSensor=SqlSensor
    )


if not _module_available("airflow.providers.mysql.operators.mysql"):
    _install_mysql_provider_stubs()

if not _module_available("airflow.providers.common.sql.sensors.sql"):
    _install_common_sql_provider_stubs()


def load_dag_module(filename: str, module_name: str) -> types.ModuleType:
    filepath = os.path.join(DAGS_PATH, filename)
    spec = importlib.util.spec_from_file_location(module_name, filepath)
    module = importlib.util.module_from_spec(spec)  # type: ignore[arg-type]
    sys.modules[module_name] = module
    spec.loader.exec_module(module)  # type: ignore[union-attr]
    return module


@pytest.fixture(scope="session")
def dag2() -> types.ModuleType:
    return load_dag_module("2_pick_medal_dag.py", "pick_medal_dag_mod")


@pytest.fixture(scope="session")
def dag3() -> types.ModuleType:
    return load_dag_module("3_pick_medal_task_dag.py", "pick_medal_task_dag_mod")


@pytest.fixture(scope="session")
def dagbag():
    from airflow.models import DagBag
    from airflow.utils import db

    db.resetdb()
    return DagBag(dag_folder=DAGS_PATH, include_examples=False)
