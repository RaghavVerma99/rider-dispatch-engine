import logging
import re

_TOKEN_RE = re.compile(r"(?i)([?&]token=)[^&\s\"]+")


def redact_token_values(value):
    if isinstance(value, str):
        return _TOKEN_RE.sub(r"\1REDACTED", value)
    if isinstance(value, tuple):
        return tuple(redact_token_values(v) for v in value)
    if isinstance(value, list):
        return [redact_token_values(v) for v in value]
    if isinstance(value, dict):
        return {k: redact_token_values(v) for k, v in value.items()}
    return value


class TokenRedactionFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact_token_values(record.msg)
        if record.args:
            record.args = redact_token_values(record.args)
        return True


def install_log_redaction() -> None:
    filter_instance = TokenRedactionFilter()
    for name in ("uvicorn.access", "uvicorn.error", "tomato", ""):
        logger = logging.getLogger(name)
        if not any(isinstance(f, TokenRedactionFilter) for f in logger.filters):
            logger.addFilter(filter_instance)
