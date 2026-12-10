class FrameTooLargeError(ValueError):
    """Кадр превышает лимит WebSocket-протокола."""


class SocketDisconnectedError(Exception):
    """Транспорт уже отключён."""
