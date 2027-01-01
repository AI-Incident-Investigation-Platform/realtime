import json
from uuid import UUID

from src.api.events.dto import (
    InboxSubscription,
    InvestigationSubscription,
    ProjectSubscription,
    SubscribeCommand,
    UnsubscribeCommand,
)
from src.api.exc.events import FrameTooLargeError


class WebSocketCommandParser:
    MAX_FRAME_SIZE = 4096

    @staticmethod
    def parse(frame: bytes) -> SubscribeCommand | UnsubscribeCommand:
        if len(frame) > WebSocketCommandParser.MAX_FRAME_SIZE:
            raise FrameTooLargeError("frame too large")
        command = json.loads(frame)
        if not isinstance(command, dict):
            raise ValueError("command must be an object")
        subscription_id = command.get("subscription_id")
        if not isinstance(subscription_id, str) or not 1 <= len(subscription_id) <= 64:
            raise ValueError("invalid subscription_id")

        match command:
            case {"action": "unsubscribe", **fields} if set(fields) == {"subscription_id"}:
                return UnsubscribeCommand(subscription_id)
            case {"action": "subscribe", "topic": "inbox", **fields} if set(fields) == {
                "subscription_id"
            }:
                return InboxSubscription(subscription_id)
            case {
                "action": "subscribe",
                "topic": "project",
                "project_id": str(project_id),
                **fields,
            } if set(fields) == {"subscription_id"}:
                return ProjectSubscription(subscription_id, UUID(project_id))
            case {
                "action": "subscribe",
                "topic": "investigation",
                "investigation_id": str(investigation_id),
                "after_sequence": after,
                **fields,
            } if set(fields) == {"subscription_id"} and type(after) is int and after >= 0:
                return InvestigationSubscription(subscription_id, UUID(investigation_id), after)
            case _:
                raise ValueError("invalid subscription command")
