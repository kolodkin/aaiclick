from __future__ import annotations

from datetime import datetime
from uuid import UUID

from ..api_model import ApiModel
from ..log_models import PageLimit, PageOffset, UtcDateTime


class AuditEntryView(ApiModel):
    id: UUID
    at: datetime
    user_id: UUID | None
    username: str | None
    auth_kind: str
    method: str
    path: str
    action: str | None
    status: int
    duration_ms: int
    client_ip: str | None


class AuditListFilter(ApiModel):
    """Filters for ``internal_api.list_audit``; ``path`` is a prefix match."""

    user_id: UUID | None = None
    username: str | None = None
    method: str | None = None
    path: str | None = None
    since: UtcDateTime | None = None
    limit: PageLimit = 50
    offset: PageOffset = 0
