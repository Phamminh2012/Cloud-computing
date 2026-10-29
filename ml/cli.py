"""Command line for the model pipeline.

  python -m ml.cli retrain            history import -> build gold.training_dataset -> train/evaluate/promote
  python -m ml.cli retrain --force    rebuild and retrain even if nothing changed
  python -m ml.cli train              training step only (dataset already built)
  python -m ml.cli config             print the effective config/model.json

Every step is idempotent (see scripts/retrain_monthly.sh); the worker restart stays in that script or is done by hand.
"""
import argparse
import json
import logging
import os
import subprocess
import sys

from ml.config import CONFIG_PATH, load_config
from ml.report import setup_logging

log = logging.getLogger("cli")


def step(module: str, *args: str, force: bool) -> None:
    command = [sys.executable, "-m", module, *args]
    log.info("running: %s", " ".join(command))
    env = {**os.environ, **({"RETRAIN_FORCE": "1"} if force else {})}
    if subprocess.run(command, env=env).returncode:
        raise SystemExit(f"step failed: {module}")


def retrain(args) -> None:
    months = f"{args.start}:{args.end}"
    if not args.skip_history:
        step("ml.history", "--months", months, force=args.force)
    if args.source == "history":
        step("ml.build_dataset", "--source", "history", "--months", months, force=args.force)
    else:
        step("ml.build_dataset", "--source", "silver", force=args.force)
    step("ml.train", *(["--force"] if args.force else []), force=args.force)


def main() -> None:
    parser = argparse.ArgumentParser(prog="ml.cli")
    commands = parser.add_subparsers(dest="command", required=True)
    r = commands.add_parser("retrain", help="whole pipeline: history -> dataset -> train")
    r.add_argument("--start", default=os.environ.get("HISTORY_START", "2025-09"), help="first month, YYYY-MM")
    r.add_argument("--end", default="latest", help="last month, YYYY-MM or 'latest' (last completed month)")
    r.add_argument("--source", choices=["history", "silver"], default="history")
    r.add_argument("--skip-history", action="store_true", help="do not import months into Bronze")
    r.add_argument("--force", action="store_true")
    t = commands.add_parser("train", help="train/evaluate/promote on the current gold.training_dataset")
    t.add_argument("--force", action="store_true")
    commands.add_parser("config", help="print the effective model config")
    args = parser.parse_args()

    if args.command == "config":
        print(f"# {CONFIG_PATH}\n{json.dumps(load_config(), indent=2)}")
        return
    setup_logging()
    {"retrain": retrain, "train": lambda a: step("ml.train", *(["--force"] if a.force else []), force=a.force)}[args.command](args)


if __name__ == "__main__":
    main()
