import clickhouse_connect
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, task

try:
    from airflow.sdk import BaseHook  # newer Airflow 3.x
except ImportError:
    from airflow.hooks.base import BaseHook  # older Airflow 3.x


BATCH_SIZE = 5000
COLUMNS = ["id", "customer", "amount", "status", "created_at"]

DDL = [
    "CREATE DATABASE IF NOT EXISTS bronze",
    "CREATE DATABASE IF NOT EXISTS silver",
    "CREATE DATABASE IF NOT EXISTS gold",
    # BRONZE: raw, append-only (a retry may duplicate rows; silver dedups)
    """CREATE TABLE IF NOT EXISTS bronze.orders_raw (
        id Int64, customer String, amount Decimal(10,2), status String,
        created_at DateTime64(6,'UTC'),
        _ingested_at DateTime64(3) DEFAULT now64(3),
        _batch_id String
    ) ENGINE = MergeTree ORDER BY id""",
    # SILVER: one row per id
    """CREATE TABLE IF NOT EXISTS silver.orders_clean (
        id Int64, customer String, amount Decimal(10,2), status String,
        created_at DateTime64(6,'UTC'), loaded_at DateTime DEFAULT now()
    ) ENGINE = ReplacingMergeTree(loaded_at) ORDER BY id""",
    """CREATE TABLE IF NOT EXISTS silver.orders_rejected (
        id Int64, customer String, amount Decimal(10,2), status String,
        created_at DateTime64(6,'UTC'), reason String, loaded_at DateTime DEFAULT now()
    ) ENGINE = ReplacingMergeTree(loaded_at) ORDER BY id""",
    # GOLD
    """CREATE TABLE IF NOT EXISTS gold.daily_sales (
        day Date, orders UInt64, revenue Decimal(18,2), updated_at DateTime
    ) ENGINE = ReplacingMergeTree(updated_at) ORDER BY day""",
    """CREATE VIEW IF NOT EXISTS gold.dq_rejections AS
       SELECT toDate(loaded_at) AS day, reason, count() AS rows
       FROM silver.orders_rejected FINAL GROUP BY day, reason""",
]

# validation rules, applied in silver
REASON = """multiIf(
    trimBoth(customer) = '', 'empty_customer',
    amount < 0.01, 'amount_not_positive',
    amount > 100, 'amount_too_large',
    status NOT IN ('new','paid','shipped','cancelled'), 'unknown_status',
    created_at < toDateTime64('2020-01-01 00:00:00', 6, 'UTC'), 'date_too_old',
    created_at > now64(6) + INTERVAL 1 DAY, 'date_in_future',
    '')"""


def ch_client():
    c = BaseHook.get_connection("clickhouse")
    return clickhouse_connect.get_client(
        host=c.host, port=c.port or 8123, username=c.login, password=c.password or "")


def wm(key):
    return int(Variable.get(key, default=0))


@dag(schedule="*/5 * * * *",
     start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Baku"),
     catchup=False, max_active_runs=1, tags=["medallion"])
def orders_medallion():

    @task
    def create_schema():
        ch = ch_client()
        for stmt in DDL:
            ch.command(stmt)

    @task
    def bronze(**context):
        pg, ch = PostgresHook(postgres_conn_id="postgres"), ch_client()
        last = wm("bronze_last_id")
        while True:
            rows = pg.get_records(
                f"SELECT {', '.join(COLUMNS)} FROM public.orders "
                "WHERE id > %s ORDER BY id LIMIT %s",
                parameters=(last, BATCH_SIZE))
            if not rows:
                break
            ch.insert("bronze.orders_raw",
                      [[*r, context["run_id"]] for r in rows],
                      column_names=COLUMNS + ["_batch_id"])
            last = rows[-1][0]
            Variable.set("bronze_last_id", str(last))

    @task
    def silver():
        ch = ch_client()
        lo = wm("silver_last_id")
        while True:
            top = ch.query(f"SELECT max(id) FROM bronze.orders_raw WHERE id > {lo}").first_row[0]
            if not top or top <= lo:
                break
            hi = min(top, lo + BATCH_SIZE)
            batch = f"""(
                SELECT id, c AS customer, a AS amount, s AS status, t AS created_at,
                       {REASON} AS reason
                FROM (
                    SELECT id,
                           argMax(customer, _ingested_at) AS c,
                           argMax(amount,   _ingested_at) AS a,
                           argMax(status,   _ingested_at) AS s,
                           argMax(created_at, _ingested_at) AS t
                    FROM bronze.orders_raw
                    WHERE id > {lo} AND id <= {hi}
                    GROUP BY id))"""
            ch.command(f"""INSERT INTO silver.orders_clean (id, customer, amount, status, created_at)
                           SELECT id, customer, amount, status, created_at FROM {batch}
                           WHERE reason = ''""")
            ch.command(f"""INSERT INTO silver.orders_rejected
                              (id, customer, amount, status, created_at, reason)
                           SELECT id, customer, amount, status, created_at, reason FROM {batch}
                           WHERE reason != ''""")
            lo = hi
            Variable.set("silver_last_id", str(lo))

    @task
    def gold():
        ch = ch_client()
        lo = wm("gold_last_id")
        hi = ch.query("SELECT max(id) FROM silver.orders_clean").first_row[0] or 0
        if hi <= lo:
            return
        # recompute only the days touched by new silver rows
        ch.command(f"""
            INSERT INTO gold.daily_sales
            SELECT toDate(created_at) AS day, count() AS orders,
                   sum(amount) AS revenue, now() AS updated_at
            FROM silver.orders_clean FINAL
            WHERE toDate(created_at) IN
                  (SELECT DISTINCT toDate(created_at) FROM silver.orders_clean
                   WHERE id > {lo} AND id <= {hi})
            GROUP BY day""")
        Variable.set("gold_last_id", str(hi))

    create_schema() >> bronze() >> silver() >> gold()


orders_medallion()