# src/utils/logger.py
import logging
import sys

# Log format: timestamp | level | logger-name | message
_FORMAT = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"

logging.basicConfig(
    stream=sys.stdout,
    level=logging.DEBUG,   # change to INFO in production
    format=_FORMAT,
)

def get_logger(name: str = "broker-api") -> logging.Logger:
    return logging.getLogger(name)

# Default logger
logger = get_logger()
