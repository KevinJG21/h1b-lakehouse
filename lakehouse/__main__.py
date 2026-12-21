"""
python -m lakehouse run                    # bronze -> silver -> gold -> warehouse
python -m lakehouse run --steps bronze silver
python -m lakehouse init-warehouse         # create the SQL Server database, tables and procs
python -m lakehouse status                 # what's been loaded so far
"""
import argparse
import logging
import time

from dotenv import load_dotenv

from lakehouse.config import Config

STEPS = ["bronze", "silver", "gold", "quality", "warehouse"]


def cmd_run(args, cfg):
    from lakehouse import bronze, gold, quality, silver, warehouse
    from lakehouse.spark import get_spark

    spark = get_spark(with_jdbc="warehouse" in args.steps)
    runners = {
        "bronze": bronze.run,
        "silver": silver.run,
        "gold": gold.run,
        "quality": quality.run,
        "warehouse": warehouse.run,
    }
    for step in STEPS:
        if step not in args.steps:
            continue
        start = time.perf_counter()
        runners[step](spark, cfg)
        logging.info("%s finished in %.1fs", step, time.perf_counter() - start)


def cmd_init_warehouse(args, cfg):
    from lakehouse import warehouse
    warehouse.init_database()


def cmd_status(args, cfg):
    from delta.tables import DeltaTable

    from lakehouse.spark import get_spark
    spark = get_spark(with_jdbc=False)
    for name in ["file_log", "watermark"]:
        path = cfg.table("_control", name)
        if DeltaTable.isDeltaTable(spark, path):
            print(name)
            spark.read.format("delta").load(path).show(50, truncate=False)
        else:
            print(f"{name}: nothing loaded yet")


def main():
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        datefmt="%H:%M:%S")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    parser = argparse.ArgumentParser(prog="lakehouse")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("--steps", nargs="+", choices=STEPS, default=STEPS)
    sub.add_parser("init-warehouse")
    sub.add_parser("status")
    args = parser.parse_args()

    cfg = Config()
    {"run": cmd_run, "init-warehouse": cmd_init_warehouse, "status": cmd_status}[args.command](args, cfg)


if __name__ == "__main__":
    main()
