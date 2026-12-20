"""Spark job: run one gold step for one day."""
import argparse
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

from transit.lakehouse import GOLD_STEPS
from transit.spark import get_spark, lakehouse_path


def run_step(spark, root: str, step: str, day: date, now: datetime) -> dict:
    """Run the step and return its result as a dict, for the task log."""
    from transit.gold.fact import stage_fact
    from transit.gold.gate import run_gate
    from transit.gold.publish import publish_dims, publish_fact
    from transit.gold.snapshots import stage_dims

    if step == "stage_dims":
        return stage_dims(spark, root, day, now)
    if step == "stage_fact":
        return stage_fact(spark, root, day, now)
    if step == "gate":
        return run_gate(spark, root, day, now)
    if step == "publish_dims":
        return publish_dims(spark, root, day, now.date())
    if step == "publish_fact":
        return {"visits": publish_fact(spark, root, day, now.date())}
    raise ValueError(f"unknown gold step {step!r}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--step", required=True, choices=sorted(GOLD_STEPS))
    parser.add_argument("--feed-date", required=True, type=date.fromisoformat)
    args = parser.parse_args(argv)

    now = datetime.now(ZoneInfo("Asia/Jerusalem"))
    result = run_step(get_spark(f"gold_{args.step}"), lakehouse_path(), args.step, args.feed_date, now)
    fields = ", ".join(f"{k} {v}" for k, v in result.items())
    print(f"gold {args.step} {args.feed_date}: {fields}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
