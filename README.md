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
docker/
├── docker-compose.yaml            # PostgreSQL + MySQL + Airflow (LocalExecutor)
├── Dockerfile                     # multi-stage: unit tests → production image
├── .env                           # паролі та UID
├── mysql/init.sql                 # GRANT для olympic_user
└── scripts/
    ├── airflow-init.sh            # db migrate + create user + register connection
    └── run_dags.sh                # запускає всі 4 DAG-и по черзі
tests/                             # pytest-набір (DAG-структура + callable-логіка)
```

Спільні константи:

| Назва             | Значення                |
|-------------------|-------------------------|
| `CONNECTION_NAME` | `mysql_db_pmryhlot`     |
| `SCHEMA`          | `olympic_dataset`       |
| `TABLE_NAME`      | `olympics_games_attic`  |

## Запуск через Docker

### Вимоги

- Docker Desktop (або Docker Engine + Compose v2)

### Старт

```bash
cd docker
docker compose up --build -d
```

Перший запуск займає ~5 хвилин (завантаження образів + збірка). Під час білду
автоматично запускається повний `pytest`-набір — якщо хоч один тест падає, образ
не збирається і контейнери не стартують. `airflow-init` після успішного білду
виконає міграцію БД, створить адміністратора та зареєструє з'єднання
`mysql_db_pmryhlot → mysql:3306`.

### Запуск усіх DAG-ів

```bash
docker compose exec airflow-scheduler bash /opt/airflow/scripts/run_dags.sh
```

Скрипт запускає DAG-и у правильному порядку та чекає завершення кожного:

1. `working_with_mysql_db` — створює схему й таблицю
2. `pick_medal_dag` — вставляє/оновлює запис про медаль
3. `check_for_correctness_dag` — перевіряє свіжість даних (запускається одразу після попереднього, поки рядок не старіший за 30 с)
4. `pick_medal_task_dag` — гілкується за типом медалі та підраховує

### Веб-інтерфейс

`http://localhost:8080` — логін: `airflow`, пароль: `airflow`

Логи кожного таска: DAGs → назва DAG → запуск → клік на таск → вкладка **Log**.

### Зупинка

```bash
# зупинити контейнери (volumes зберігаються)
docker compose down

# повний скид разом з даними
docker compose down -v
```

### Порти

| Сервіс   | Хост          | Призначення              |
|----------|---------------|--------------------------|
| Airflow  | localhost:8080 | веб-інтерфейс            |
| MySQL    | localhost:3307 | прямий доступ до даних   |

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
| `conditional_success` | `PythonOperator`        | логує підрахунок переможної гілки (trigger rule `none_failed_min_one_success`) |
| `conditional_delay`   | `PythonOperator`        | спить випадковий час 28–38 с                                                   |

### 4. `check_for_correctness_dag` — `4_check_for_correctness_dag.py`

Перевіряє свіжість даних у таблиці.

| Task              | Оператор    | Що робить                                                                              |
|-------------------|-------------|----------------------------------------------------------------------------------------|
| `check_freshness` | `SqlSensor` | поукає кожні 5 с (timeout 60 с): чи є рядок із `updated_at` за останні 30 секунд       |

## Скріншоти

### Падіння сенсора при затримці > 30 секунд

![check_for_correctness_dag failures](screenshots/check_for_correctness_with_sensor.png)

Веб-інтерфейс Airflow показує статистику `check_for_correctness_dag`: **18 успішних** і **7 невдалих** запусків.
Сенсор падає тоді, коли перед ним виконується `pick_medal_task_dag` із затримкою `conditional_delay` (28–38 с) — за цей час поле `updated_at` в таблиці стає старішим за 30 с, і `SqlSensor` вичерпує свій 60-секундний timeout.

### Записи в таблиці чемпіонів

![medals_records](screenshots/medals_records.png)

Результат запиту `SELECT medal_type, count, champion_name, sport FROM olympics_games_attic` у MySQL Workbench.
Видно накопичені upsert-записи після кількох запусків пайплайну: чемпіони (Sosios, Phoebos, Patroclos, Achilles) з дисциплінами (Javelin Throw, Discus Throw, Long Jump) та лічильниками медалей.

## Залежності

- `apache-airflow==2.9.3`
- `apache-airflow-providers-mysql==5.6.3`
- `apache-airflow-providers-common-sql==1.14.2`

Точні версії — у `requirements.txt`. Dev-залежності (`pytest`, `pytest-cov`) — у `requirements-dev.txt`.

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
