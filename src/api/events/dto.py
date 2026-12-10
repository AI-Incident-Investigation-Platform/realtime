from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class InvestigationSubscription:
    subscription_id: str
    investigation_id: UUID
    after_sequence: int


@dataclass(frozen=True)
class ProjectSubscription:
    subscription_id: str
    project_id: UUID


@dataclass(frozen=True)
class InboxSubscription:
    subscription_id: str


@dataclass(frozen=True)
class UnsubscribeCommand:
    subscription_id: str


type SubscribeCommand = InvestigationSubscription | ProjectSubscription | InboxSubscription
