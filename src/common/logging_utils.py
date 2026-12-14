"""Structured logging and stage row-count helpers."""

from __future__ import annotations

import logging
import sys


def get_logger(name: str = "ecom_pipeline", level: int = logging.INFO) -> logging.Logger:
    """Return a configured stream logger without duplicate handlers."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    return logger


def log_stage_counts(
    logger: logging.Logger,
    stage: str,
    table_name: str,
    rows_in: int,
    rows_out: int,
) -> None:
    """Log input and output row counts for a pipeline stage."""
    dropped = rows_in - rows_out
    logger.info(
        "stage=%s table=%s rows_in=%d rows_out=%d delta=%+d",
        stage,
        table_name,
        rows_in,
        rows_out,
        -dropped,
    )
