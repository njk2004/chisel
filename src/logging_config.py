import logging
import json
import sys
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from src.config import CONFIG


# Attributes every LogRecord has. Anything else on a record came from
# `extra={...}` (or log_with_context) and is the structured context we want
# to print. The formatters used to look only for `extra_fields`, so the
# `extra={"column": ..., "J_before": ...}` calls throughout src/ were
# silently dropped from every log line.
_STANDARD_ATTRS = set(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | {"message", "asctime", "taskName"}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


def _extra_of(record: logging.LogRecord) -> Dict[str, Any]:
    extra = {k: v for k, v in vars(record).items() if k not in _STANDARD_ATTRS and k != "extra_fields"}
    extra.update(getattr(record, "extra_fields", None) or {})
    return extra


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log_data = {
            "timestamp": _utc_now_iso(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }

        log_data.update(_extra_of(record))

        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        return json.dumps(log_data, default=str)


class TextFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        base = f"{_utc_now_iso()} [{record.levelname}] {record.name}: {record.getMessage()}"
        extra_fields = _extra_of(record)
        if extra_fields:
            base += " " + " ".join(f"{k}={v}" for k, v in extra_fields.items())
        if record.exc_info:
            base += "\n" + self.formatException(record.exc_info)
        return base


def setup_logging(config: Optional[object] = None):
    cfg = config or CONFIG
    level = getattr(logging, cfg.log_level.upper(), logging.INFO)

    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)

    if cfg.log_format.lower() == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(TextFormatter())

    root_logger.addHandler(handler)

    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger("pyspark").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


class LogContext:
    def __init__(self, logger: logging.Logger, **kwargs):
        self.logger = logger
        self.extra = kwargs
        self.old_factory = logging.getLogRecordFactory()

    def __enter__(self):
        def record_factory(*args, **kwargs):
            record = self.old_factory(*args, **kwargs)
            record.extra_fields = self.extra
            return record
        logging.setLogRecordFactory(record_factory)
        return self

    def __exit__(self, *args):
        logging.setLogRecordFactory(self.old_factory)


def log_with_context(logger: logging.Logger, level: int, message: str, **kwargs):
    extra = {"extra_fields": kwargs}
    logger.log(level, message, extra=extra)