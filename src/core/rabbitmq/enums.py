from enum import StrEnum


class LiveExchange(StrEnum):
    INCIDENTS = "incidents.live"
    CONTENT = "content.live"
    NOTIFICATIONS = "notifications.live"
    AUTH = "auth.live"
    PROJECTS = "projects.live"
