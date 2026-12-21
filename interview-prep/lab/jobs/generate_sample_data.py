"""Simulates the legacy Hadoop side: a daily card-transaction extract landing as Parquet,
like a Hive table partition exported with DistCp:  <landing>/transactions/dt=YYYY-MM-DD/part-*.parquet

It deliberately includes problems a real migration hits: duplicate rows, late corrections of an earlier
transaction (same txn_id, newer updated_at), NULL keys and negative amounts.
"""
import datetime as dt
import random
from decimal import Decimal

from pyspark.sql import Row
from pyspark.sql import types as T

from common.args import parse_args
from common.spark_session import get_logger, get_spark

log = get_logger("generate_sample_data")

SCHEMA = T.StructType([
    T.StructField("txn_id", T.StringType()),
    T.StructField("card_number", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("customer_name", T.StringType()),
    T.StructField("phone", T.StringType()),
    T.StructField("email", T.StringType()),
    T.StructField("merchant", T.StringType()),
    T.StructField("mcc", T.StringType()),
    T.StructField("amount", T.DecimalType(18, 2)),
    T.StructField("currency", T.StringType()),
    T.StructField("txn_ts", T.TimestampType()),
    T.StructField("updated_at", T.TimestampType()),
])

MERCHANTS = [("Amazon", "5942"), ("Starbucks", "5814"), ("Shell", "5541"), ("Grab", "4121"), ("NTUC FairPrice", "5411")]
NAMES = ["Asha Rao", "Wei Ling Tan", "Rahul Mehta", "Fatima Khan", "John Lee", "Priya Nair"]


def make_rows(run_date: dt.date, n: int, seed: int):
    rnd = random.Random(seed)
    base = dt.datetime.combine(run_date, dt.time())
    rows = []
    for i in range(n):
        cust = rnd.randrange(len(NAMES))
        merchant, mcc = rnd.choice(MERCHANTS)
        ts = base + dt.timedelta(seconds=rnd.randrange(86400))
        rows.append(Row(
            txn_id=f"T{run_date:%Y%m%d}{i:06d}",
            card_number=f"4111{cust:04d}{rnd.randrange(10**8):08d}",
            customer_id=f"C{cust:05d}",
            customer_name=NAMES[cust],
            phone=f"+65{rnd.randrange(80000000, 99999999)}",
            email=f"{NAMES[cust].split()[0].lower()}@example.com",
            merchant=merchant, mcc=mcc,
            amount=Decimal(f"{rnd.uniform(1, 500):.2f}"),
            currency="SGD", txn_ts=ts, updated_at=ts,
        ))
    # data problems
    rows.append(rows[0])                                               # exact duplicate
    rows.append(Row(**{**rows[1].asDict(), "txn_id": None}))         # NULL key -> reject
    rows.append(Row(**{**rows[2].asDict(), "txn_id": "BAD" + rows[2].txn_id,
                       "amount": Decimal("-5.00")}))  # negative amount -> reject
    return rows


def make_day(run_date: dt.date, n: int):
    rows = make_rows(run_date, n, seed=run_date.toordinal())
    # late correction of yesterday's first transaction: same txn_id and txn_ts, new amount, newer updated_at
    original = make_rows(run_date - dt.timedelta(days=1), n, seed=(run_date - dt.timedelta(days=1)).toordinal())[0]
    corrected_at = dt.datetime.combine(run_date, dt.time(1, 0))
    rows.append(Row(**{**original.asDict(), "amount": Decimal("999.99"), "updated_at": corrected_at}))
    return rows


def main():
    args = parse_args(__doc__, lambda p: p.add_argument("--rows", type=int, default=200))
    spark = get_spark("generate_sample_data")
    rows = make_day(args.run_date, args.rows)
    path = f"{args.landing_path}/transactions/dt={args.run_date}"
    spark.createDataFrame(rows, SCHEMA).coalesce(1).write.mode("overwrite").parquet(path)
    log.info("Wrote %d rows to %s", len(rows), path)


if __name__ == "__main__":
    main()
