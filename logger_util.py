import logging
import threading
from pathlib import Path
from typing import Optional

_LOG_LOCK = threading.Lock()


def setup_logger(name: str, log_file: Path) -> logging.Logger:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not logger.handlers:
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)

        logger.addHandler(file_handler)
        logger.addHandler(stream_handler)

    return logger


def log_event(
    logger: logging.Logger,
    event: str,
    message: str,
    job_id: Optional[str] = None,
    error: Optional[str] = None,
    level: int = logging.INFO,
) -> None:
    parts = [f"event={event}"]
    if job_id:
        parts.append(f"job_id={job_id}")
    parts.append(f"msg={message}")
    if error:
        parts.append(f"error={error}")
    line = " | ".join(parts)
    with _LOG_LOCK:
        logger.log(level, line)