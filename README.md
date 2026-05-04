# airflow_practice_1

Навчальний набір DAG-ів для Apache Airflow на тему «Стародавні Олімпійські ігри».
DAG-и записують, оновлюють і перевіряють медалі давньогрецьких чемпіонів у MySQL-таблиці.

## Структура

```
dags/
├── 1_create_table_dag.py          # створення схеми та таблиці
├── 2_pick_medal_dag.py            # запис випадкової медалі (PythonOperator + Hook)
├── 3_pick_medal_task_dag.py       # запис медалі через гілкування + підрахунок (BranchPythonOperator)
├── 4_check_for_correctness_dag.py # сенсор свіжості даних (SqlSensor)
├── mysql_utils.py                 # CONNECTION_NAME / SCHEMA / TABLE_NAME
└── util.py                        # DEFAULT_ARGS, enum Medal (Bronze/Silver/Gold)
tests/                              # pytest-набір (DAG-структура + callable-логіка)
```

Спільні константи:

| Назва             | Значення                |
|-------------------|-------------------------|
| `CONNECTION_NAME` | `goit_mysql_db`         |
| `SCHEMA`          | `olympic_dataset`       |
| `TABLE_NAME`      | `olympics_games_attic`  |

## DAG-и

### 1. `working_with_mysql_db` — `1_create_table_dag.py`

Готує сховище для всіх інших DAG-ів.

| Task           | Оператор        | Опис                                                                                  |
|----------------|-----------------|---------------------------------------------------------------------------------------|
| `create_schema`| `MySqlOperator` | `CREATE DATABASE IF NOT EXISTS olympic_dataset`                                       |
| `create_table` | `MySqlOperator` | Створює `olympics_games_attic` з полями `champion_name`, `sport`, `medal_type`, `count`, `created_at`, `updated_at` |

Залежність: `create_schema >> create_table`.

### 2. `pick_medal_dag` — `2_pick_medal_dag.py`

Випадково генерує запис про медаль і робить **upsert** через `MySqlHook`.

```
get_antient_olympic_discipline ──┐
get_antient_olympics_champion_name ─┼─▶ push_medal
get_medal ───────────────────────┘
```

| Task                                 | Що робить                                                                       |
|--------------------------------------|---------------------------------------------------------------------------------|
| `get_antient_olympic_discipline`     | випадкова дисципліна з `["Discus Throw", "Long Jump", "Javelin Throw"]`        |
| `get_antient_olympics_champion_name` | випадковий чемпіон з `["Patroclos", "Achilles", "Sosios", "Phoebos"]`           |
| `get_medal`                          | випадкове значення `Medal` (`Bronze`/`Silver`/`Gold`)                           |
| `push_medal`                         | читає трійку через XCom, шукає рядок у БД; якщо є — `count += 1`, інакше `INSERT` |

### 3. `pick_medal_task_dag` — `3_pick_medal_task_dag.py`

Гілкування за типом медалі та підрахунок наявних у БД.

```
get_medal ─▶ branch_medal_count ─┬─▶ count_bronze_medals ─┐
                                  ├─▶ count_silver_medals ─┼─▶ conditional_success ─▶ conditional_delay
                                  └─▶ count_gold_medals ───┘
```

| Task                  | Оператор                | Що робить                                                                            |
|-----------------------|-------------------------|--------------------------------------------------------------------------------------|
| `get_medal`           | `PythonOperator`        | повертає випадкову медаль                                                            |
| `branch_medal_count`  | `BranchPythonOperator`  | за значенням з XCom обирає одну з трьох гілок `count_*_medals`                        |
| `count_bronze/silver/gold_medals` | `MySqlOperator` | `SELECT COUNT(*) ... WHERE medal_type = %s`, штовхає результат у XCom                |
| `conditional_success` | `PythonOperator`        | логує підрахунок переможної гілки, виставляє стан DagRun у `SUCCESS` (trigger rule `none_failed_min_one_success`) |
| `conditional_delay`   | `PythonOperator`        | якщо DagRun у `SUCCESS` — спить рандомний час (1–38 с)                                |

### 4. `check_for_correctness_dag` — `4_check_for_correctness_dag.py`

Перевіряє свіжість даних у таблиці.

| Task              | Оператор    | Що робить                                                                              |
|-------------------|-------------|----------------------------------------------------------------------------------------|
| `check_freshness` | `SqlSensor` | поукає кожні 5 с (timeout 60 с): чи є рядок із `updated_at` за останні 30 секунд       |

## Залежності

- `apache-airflow==2.9.3`
- `apache-airflow-providers-mysql==5.6.3`
- `apache-airflow-providers-common-sql==1.14.2`

Точні версії — у `requirements.txt`. Dev-залежності (`pytest`, `pytest-cov`) — у `requirements-dev.txt`.

Connection `goit_mysql_db` потрібно створити в Airflow UI або через CLI (`Conn Id`: `goit_mysql_db`, тип `MySQL`).

## Тести

```bash
pip install -r requirements-dev.txt
pytest
```

Конфіг pytest/coverage — у `pyproject.toml`. За замовчуванням виводиться term-звіт покриття по `dags/`. HTML-звіт:

```bash
pytest --cov-report=html   # → htmlcov/index.html
```

Тести покривають:

- структуру DAG-ів (`tests/test_dag_structure.py`) — кількість тасків, їхні id, залежності;
- логіку python-callable у `pick_medal_dag` (`tests/test_pick_medal_callables.py`) — поведінку upsert через мок `MySqlHook`, валідацію XCom;
- callable у `pick_medal_task_dag` (`tests/test_pick_medal_task_callables.py`) — гілкування, conditional success/delay;
- утиліти (`tests/test_util.py`) — enum `Medal`, `DEFAULT_ARGS`.

`tests/conftest.py` робить два важливих кроки:
1. Якщо провайдери `mysql`/`common.sql` не встановлені, встановлює стаб-класи на основі `BaseOperator`/`BaseSensorOperator`, щоб DAG-и реєстрували таски без реального драйвера MySQL.
2. Викликає `airflow.utils.db.resetdb()` для фікстури `dagbag`, бо `DagBag.get_dag()` робить SQL-запит до Airflow-метабази.
