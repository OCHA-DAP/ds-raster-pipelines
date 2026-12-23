import argparse

from src.config.settings import load_pipeline_config
from src.pipelines.seas5_pipeline import SEAS5Pipeline

# Each variable has its own config file in src/config/
VARIABLE_CONFIGS = {
    "precip": "seas5",
    "t2m": "seas5_t2m",
    # Precipitation members into the member store, with no COGs written
    "precip-members": "seas5_precip_members",
}


def parse_arguments(base_parser):
    parser = argparse.ArgumentParser(parents=[base_parser])
    parser.add_argument(
        "--start-year", type=int, required=False, help="Start year for data processing"
    )
    parser.add_argument(
        "--end-year", type=int, required=False, help="End year for data processing"
    )
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="Whether to check and backfill for any missing dates (only 2024 onwards)",
    )
    parser.add_argument("--update", action="store_true", help="Run in update mode")
    parser.add_argument(
        "--variable",
        choices=list(VARIABLE_CONFIGS),
        default="precip",
        help=(
            "Variable to retrieve. precip-members is only retrieved from the MARS "
            "archive. t2m comes from the real-time delivery with --update, and "
            "from the MARS archive for a year range before 2027."
        ),
    )
    return parser.parse_args()


def main(base_parser):
    args = parse_arguments(base_parser)
    settings = load_pipeline_config(VARIABLE_CONFIGS[args.variable])
    settings.update(
        {
            "mode": args.mode,
            "is_update": args.update,
            "backfill": args.backfill,
            "start_year": args.start_year,
            "end_year": args.end_year,
            "log_level": args.log_level,
            "use_cache": args.use_cache,
        }
    )

    pipeline = SEAS5Pipeline(**settings)
    pipeline.run_pipeline()
