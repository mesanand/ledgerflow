"""Command-line interface: ``ledgerflow run`` is the one command that does everything."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date, datetime

from ledgerflow.config import get_paths


def _date(s: str) -> date:
    return date.fromisoformat(s)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ledgerflow", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="generate -> ingest -> dbt -> ML -> dbt -> evaluate")
    run.add_argument(
        "--no-regenerate", action="store_true", help="reuse existing synthetic source data"
    )
    run.add_argument(
        "--as-of",
        type=datetime.fromisoformat,
        default=None,
        help="simulated provider clock for incremental syncs, e.g. 2026-06-30T06:00",
    )
    run.add_argument("--start", type=_date, default=None)
    run.add_argument("--end", type=_date, default=None)
    run.add_argument("--seed", type=int, default=42)
    run.add_argument("--docs", action="store_true", help="also build the static dbt docs site")
    run.add_argument(
        "--scale", type=float, default=None, help="multiply transaction volume (benchmarking)"
    )

    gen = sub.add_parser("generate", help="only (re)generate synthetic source data")
    gen.add_argument("--seed", type=int, default=42)
    gen.add_argument("--start", type=_date, default=None)
    gen.add_argument("--end", type=_date, default=None)

    ing = sub.add_parser("ingest", help="incremental sync from the mock bank API into raw")
    ing.add_argument("--as-of", type=datetime.fromisoformat, default=None)

    sub.add_parser("evaluate", help="score the warehouse against ground truth")

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s | %(message)s"
    )
    paths = get_paths()

    from ledgerflow.generator.synthetic import GeneratorConfig

    def gen_config() -> GeneratorConfig:
        kw: dict = {"seed": args.seed}
        if args.start:
            kw["start_date"] = args.start
        if args.end:
            kw["end_date"] = args.end
        if getattr(args, "scale", None):
            kw["activity_multiplier"] = GeneratorConfig.activity_multiplier * args.scale
            kw["local_pool_size"] = int(GeneratorConfig.local_pool_size * max(1.0, args.scale**0.5))
        return GeneratorConfig(**kw)

    if args.cmd == "run":
        from ledgerflow.pipeline import run_pipeline

        result = run_pipeline(
            paths, gen_config(), regenerate=not args.no_regenerate, as_of=args.as_of, docs=args.docs
        )
        ev = result["stages"]["evaluate"]
        print(
            json.dumps(
                {
                    "total_seconds": result["total_seconds"],
                    "transactions": ev["coverage"]["transactions_in_fact"],
                    "categorization_accuracy": ev["categorization"]["overall_accuracy"],
                    "anomaly_recall": ev["anomalies"]["recall"],
                    "anomaly_precision": ev["anomalies"]["precision"],
                },
                indent=2,
            )
        )
    elif args.cmd == "generate":
        from ledgerflow.generator.synthetic import generate_to_disk

        print(json.dumps(generate_to_disk(paths, gen_config()), indent=2))
    elif args.cmd == "ingest":
        from ledgerflow.ingestion.bank_api import MockBankAPI
        from ledgerflow.ingestion.loader import load_accounts, load_user_labels, sync_transactions

        client = MockBankAPI(paths.bank_event_log, paths.bank_accounts, as_of=args.as_of)
        load_accounts(client, paths)
        res = sync_transactions(client, paths).as_dict()
        res["user_labels"] = load_user_labels(paths)
        print(json.dumps(res, indent=2))
    elif args.cmd == "evaluate":
        from ledgerflow.evaluation import evaluate_pipeline

        print(json.dumps(evaluate_pipeline(paths), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
