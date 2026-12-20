#!/usr/bin/env python3
"""
Quick conversion script for bronze parser output

This script provides a simple interface to convert the bronze parser's JSON output
to Parquet format with proper directory structure.
"""

import sys
import os
from pathlib import Path
import subprocess
import logging

# Add the current directory to the path to import our converter
sys.path.insert(0, str(Path(__file__).parent))

from convert_json_to_parquet import convert_directory, convert_json_to_parquet

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def convert_bronze_output(json_dir: str, parquet_dir: str = None) -> None:
    """
    Convert bronze parser JSON output to Parquet format

    Args:
        json_dir: Directory containing JSON files from bronze parser
        parquet_dir: Output directory for Parquet files (optional)
    """
    json_path = Path(json_dir)

    if not json_path.exists():
        logger.error(f"JSON directory does not exist: {json_dir}")
        sys.exit(1)

    # Default output directory
    if parquet_dir is None:
        parquet_dir = str(json_path.parent / f"{json_path.name}_parquet")

    parquet_path = Path(parquet_dir)

    logger.info(f"Converting bronze output from {json_path} to {parquet_path}")

    # Convert all JSON files
    convert_directory(json_path, parquet_path)

    logger.info(f"Conversion completed! Parquet files saved to: {parquet_path}")

    # Print summary
    parquet_files = list(parquet_path.glob("*.parquet"))
    logger.info(f"Generated {len(parquet_files)} Parquet files:")
    for parquet_file in sorted(parquet_files):
        size_mb = parquet_file.stat().st_size / (1024 * 1024)
        logger.info(f"  - {parquet_file.name} ({size_mb:.2f} MB)")

def main():
    import argparse

    parser = argparse.ArgumentParser(description='Convert CS2 bronze parser JSON output to Parquet')
    parser.add_argument('json_dir', help='Directory containing JSON files from bronze parser')
    parser.add_argument('--output', '-o', help='Output directory for Parquet files (optional)')

    args = parser.parse_args()

    convert_bronze_output(args.json_dir, args.output)

if __name__ == "__main__":
    main()