# ── Stage 1: base — спільні системні пакети та провайдери ─────────────────
FROM apache/airflow:2.9.3 AS base
USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      default-libmysqlclient-dev \
      pkg-config \
      gcc \
      gosu && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*
USER airflow
RUN pip install --no-cache-dir \
    "apache-airflow-providers-mysql==5.6.3" \
    "apache-airflow-providers-common-sql==1.14.2"

# ── Stage 2: test — запускаємо pytest; якщо падає — білд зупиняється ──────
FROM base AS test
# Явно перевизначаємо env базового образу, щоб тести завжди бачили SQLite
ENV AIRFLOW__CORE__UNIT_TEST_MODE=True \
    AIRFLOW_HOME=/tmp/airflow_test \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow_test/airflow.db
RUN mkdir -p /tmp/airflow_test
COPY --chown=airflow:root requirements.txt requirements-dev.txt pyproject.toml /opt/airflow/
RUN pip install --no-cache-dir -r /opt/airflow/requirements-dev.txt
COPY --chown=airflow:root dags/  /opt/airflow/dags/
COPY --chown=airflow:root tests/ /opt/airflow/tests/
WORKDIR /opt/airflow
RUN pytest --no-header -q && touch /tmp/tests_passed

# ── Stage 3: final — production-образ без dev-залежностей ─────────────────
FROM base AS final
# Примусово виконує stage test: якщо тести впали — COPY не виконається
COPY --from=test /tmp/tests_passed /tmp/tests_passed
