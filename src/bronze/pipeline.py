"""Command line entry point for local Bronze ingestion."""
import argparse, logging
from src.common.storage import storage_from_env
from src.bronze.ingestion import ingest_batch

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id", choices=["DAY1", "DAY2", "DAY3"])
    parser.add_argument("source_dir")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(); logging.basicConfig(level=getattr(logging, args.log_level.upper()))
    ingest_batch(args.batch_id, args.source_dir, storage_from_env())

if __name__ == "__main__": main()
