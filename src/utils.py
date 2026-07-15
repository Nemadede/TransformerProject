import logging

log = logging.getLogger(__name__)

_CREATION_PATTERNS = ("creat",)
_UPDATE_PATTERNS   = ("updat", "modif")


def detect_date_cols(records: list[dict]) -> tuple[str | None, str | None]:
    """
    Inspect the first record's keys for columns that look like creation or
    update timestamps based on common naming patterns (case-insensitive).

    Returns (date_creation_col, date_update_col), either may be None if no
    matching column is found.
    """
    date_creation_col = None
    date_update_col   = None

    for key in records[0].keys():
        k = key.lower()
        if date_creation_col is None and any(p in k for p in _CREATION_PATTERNS):
            date_creation_col = key
        if date_update_col is None and any(p in k for p in _UPDATE_PATTERNS):
            date_update_col = key

    log.info("Detected date cols — creation: %s, update: %s", date_creation_col, date_update_col)
    return date_creation_col, date_update_col