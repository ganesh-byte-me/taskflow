import json
import logging
from datetime import UTC, datetime


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for field in (
            "job_id", "event_id", "method", "path", "status_code", "duration_ms",
            "error_type", "retry_in", "attempt", "job_status", "job_count",
        ):
            if hasattr(record, field):
                entry[field] = getattr(record, field)
        return json.dumps(entry)


def configure_logging(level: str) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logger = logging.getLogger("taskflow")
    logger.handlers = [handler]
    logger.setLevel(level)
    logger.propagate = False
