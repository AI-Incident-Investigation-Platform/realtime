class HistoryNotFoundError(Exception):
    """Расследование или история не найдены."""


class HistoryUnavailableError(Exception):
    """Не удалось получить историю из incidents."""
