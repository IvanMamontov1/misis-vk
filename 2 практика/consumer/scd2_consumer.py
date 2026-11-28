"""CDC-поток Debezium -> SCD Type 2 в Iceberg (через Trino), микробатчами.

Каждые BATCH_SECONDS:
  1. забираем пачку событий из Kafka (без авто-коммита оффсетов);
  2. пишем их как есть в bronze.accounts_cdc_raw (аудит, перепроигрывание);
  3. одним MERGE (= один снапшот Iceberg, атомарно) закрываем текущие версии и вставляем новые
     в silver.dim_account_scd2;
  4. только после успешной записи коммитим оффсеты в Kafka (at-least-once).
Повторная доставка не задваивает историю: событие с lsn <= уже применённого для ключа пропускается.

`python scd2_consumer.py --selftest` проверяет логику построения версий без Kafka и Trino.
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

OPEN_END = "9999-12-31 23:59:59.000000"
COLS = ["account_no", "owner_name", "city", "status"]

DDL = [
    "CREATE SCHEMA IF NOT EXISTS lakehouse.bronze",
    "CREATE SCHEMA IF NOT EXISTS lakehouse.silver",
    """CREATE TABLE IF NOT EXISTS lakehouse.bronze.accounts_cdc_raw (
        kafka_partition integer, kafka_offset bigint, op varchar, source_lsn bigint,
        source_ts timestamp(6) with time zone, account_id integer,
        before_json varchar, after_json varchar, ingested_at timestamp(6) with time zone
    ) WITH (format = 'PARQUET', partitioning = ARRAY['day(ingested_at)'])""",
    """CREATE TABLE IF NOT EXISTS lakehouse.silver.dim_account_scd2 (
        account_sk varchar, account_id integer, account_no varchar, owner_name varchar,
        city varchar, status varchar,
        valid_from timestamp(6) with time zone, valid_to timestamp(6) with time zone,
        is_current boolean, source_op varchar, source_lsn bigint,
        loaded_at timestamp(6) with time zone
    ) WITH (format = 'PARQUET')""",
]


# чистая логика SCD2
def parse(msg_value: bytes):
    """Debezium envelope (schemas.enable=false) -> плоское событие."""
    v = json.loads(msg_value)
    row = v["after"] if v["op"] != "d" else v["before"]
    return {
        "op": v["op"],
        "lsn": int(v["source"]["lsn"]),
        "ts_ms": int(v["source"]["ts_ms"]),
        "account_id": int(row["account_id"]),
        "after": v["after"],
        "before": v["before"],
    }


def build_rows(events, applied_lsn):
    """События пачки (в порядке оффсетов) -> строки для MERGE.

    applied_lsn: {account_id: максимальный lsn, уже лежащий в SCD2}.
    Возвращает список dict с kind = 'close' (закрыть текущую версию) | 'version' (новая версия).
    """
    by_key = {}
    for e in events:
        if e["lsn"] <= applied_lsn.get(e["account_id"], -1):
            continue  # повторная доставка: уже применено
        by_key.setdefault(e["account_id"], []).append(e)

    rows = []
    for key, evs in by_key.items():
        # текущая версия в таблице (если есть) закрывается моментом первого нового события
        rows.append({"kind": "close", "account_id": key, "valid_to": evs[0]["ts_ms"]})
        for i, e in enumerate(evs):
            if e["op"] == "d":
                continue  # удаление = только закрытие предыдущей версии
            nxt = evs[i + 1]["ts_ms"] if i + 1 < len(evs) else None
            rows.append({
                "kind": "version", "account_id": key, "op": e["op"], "lsn": e["lsn"],
                "valid_from": e["ts_ms"], "valid_to": nxt, "is_current": nxt is None,
                **{c: e["after"][c] for c in COLS},
            })
    return rows


# SQL-литералы
def s(v):
    return "CAST(NULL AS varchar)" if v is None else "'" + str(v).replace("'", "''") + "'"


def ts(ms):
    if ms is None:
        return f"TIMESTAMP '{OPEN_END} UTC'"
    d = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return f"TIMESTAMP '{d:%Y-%m-%d %H:%M:%S.%f} UTC'"


def merge_sql(rows):
    vals = []
    for r in rows:
        if r["kind"] == "close":
            vals.append(f"('close', {r['account_id']}, CAST(NULL AS varchar), "
                        + ", ".join(["CAST(NULL AS varchar)"] * len(COLS))
                        + f", CAST(NULL AS timestamp(6) with time zone), {ts(r['valid_to'])}, false, "
                        "CAST(NULL AS varchar), CAST(NULL AS bigint))")
        else:
            vals.append(f"('version', {r['account_id']}, {s(str(r['account_id']) + '-' + str(r['lsn']))}, "
                        + ", ".join(s(r[c]) for c in COLS)
                        + f", {ts(r['valid_from'])}, {ts(r['valid_to'])}, {str(r['is_current']).lower()}, "
                        f"{s(r['op'])}, CAST({r['lsn']} AS bigint))")
    return f"""
MERGE INTO lakehouse.silver.dim_account_scd2 t
USING (VALUES {', '.join(vals)}) AS src(kind, account_id, account_sk, {', '.join(COLS)},
      valid_from, valid_to, is_current, source_op, source_lsn)
ON t.account_id = src.account_id AND t.is_current AND src.kind = 'close'
WHEN MATCHED THEN UPDATE SET valid_to = src.valid_to, is_current = false
WHEN NOT MATCHED AND src.kind = 'version' THEN INSERT
  (account_sk, account_id, {', '.join(COLS)}, valid_from, valid_to, is_current, source_op, source_lsn, loaded_at)
  VALUES (src.account_sk, src.account_id, {', '.join('src.' + c for c in COLS)}, src.valid_from, src.valid_to,
          src.is_current, src.source_op, src.source_lsn, current_timestamp(6))"""


def raw_sql(batch):
    vals = []
    for m, e in batch:
        vals.append(f"({m.partition()}, {m.offset()}, {s(e['op'])}, {e['lsn']}, {ts(e['ts_ms'])}, "
                    f"{e['account_id']}, {s(json.dumps(e['before'], ensure_ascii=False) if e['before'] else None)}, "
                    f"{s(json.dumps(e['after'], ensure_ascii=False) if e['after'] else None)}, current_timestamp(6))")
    return "INSERT INTO lakehouse.bronze.accounts_cdc_raw VALUES " + ", ".join(vals)


# цикл микробатчей
def main():
    import trino
    from confluent_kafka import Consumer

    conn = trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=8080, user="scd2-loader", catalog="lakehouse")
    cur = conn.cursor()

    def q(sql):
        cur.execute(sql)
        return cur.fetchall()

    for _ in range(60):
        try:
            for stmt in DDL:
                q(stmt)
            break
        except Exception as ex:  # каталог/Trino ещё поднимаются
            print("waiting for trino/catalog:", ex, flush=True)
            time.sleep(5)
    else:
        sys.exit("trino/catalog not ready")

    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "group.id": "scd2-loader",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([os.environ["TOPIC"]])
    window = int(os.getenv("BATCH_SECONDS", "10"))
    print(f"scd2-loader started, micro-batch every {window}s", flush=True)

    while True:
        batch, deadline = [], time.time() + window
        while time.time() < deadline:
            for m in consumer.consume(num_messages=500, timeout=1.0):
                if m.error() or m.value() is None:
                    continue
                batch.append((m, parse(m.value())))
        if not batch:
            continue

        keys = sorted({e["account_id"] for _, e in batch})
        applied = dict(q("SELECT account_id, max(source_lsn) FROM lakehouse.silver.dim_account_scd2 "
                         f"WHERE account_id IN ({', '.join(map(str, keys))}) GROUP BY account_id"))
        rows = build_rows([e for _, e in batch], applied)

        q(raw_sql(batch))
        if rows:
            q(merge_sql(rows))
        consumer.commit(asynchronous=False)
        ops = {}
        for _, e in batch:
            ops[e["op"]] = ops.get(e["op"], 0) + 1
        print(f"batch: {len(batch)} events {ops} -> {sum(r['kind'] == 'version' for r in rows)} new versions, "
              f"{len(keys)} keys", flush=True)


# self-check
def selftest():
    def ev(op, lsn, ts_ms, key, **after):
        a = {"account_no": "LS", "owner_name": "A", "city": "X", "status": "active", **after}
        return {"op": op, "lsn": lsn, "ts_ms": ts_ms, "account_id": key, "after": None if op == "d" else a,
                "before": None}

    # снапшот + два апдейта одного ключа в одной пачке + удаление другого ключа
    rows = build_rows([ev("r", 10, 1000, 1), ev("u", 20, 2000, 1, owner_name="B"),
                       ev("u", 30, 3000, 1, city="Y"), ev("d", 40, 4000, 2)], {2: 5})
    v1 = [r for r in rows if r["kind"] == "version" and r["account_id"] == 1]
    assert [(r["valid_from"], r["valid_to"], r["is_current"]) for r in v1] == \
        [(1000, 2000, False), (2000, 3000, False), (3000, None, True)], v1
    assert v1[1]["owner_name"] == "B" and v1[2]["city"] == "Y"
    assert {"kind": "close", "account_id": 2, "valid_to": 4000} in rows
    assert not [r for r in rows if r["kind"] == "version" and r["account_id"] == 2]

    # повторная доставка уже применённого не порождает версий
    assert build_rows([ev("u", 20, 2000, 1)], {1: 30}) == []
    assert "MERGE INTO" in merge_sql(rows) and "O''Hara" in s("O'Hara")
    print("selftest ok")


if __name__ == "__main__":
    selftest() if "--selftest" in sys.argv else main()
