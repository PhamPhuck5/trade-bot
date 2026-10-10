from enum import StrEnum

from pydantic import Field

from predict_engine.data.contracts import FrozenModel


class LateRequestAction(StrEnum):
    WARN = "warn"
    BLOCK = "block"


class RuntimePolicy(FrozenModel):
    maximum_request_delay_seconds: int | None = Field(default=None, ge=0)
    late_request_action: LateRequestAction = LateRequestAction.WARN
    maximum_future_skew_seconds: int = Field(default=0, ge=0)
    block_unknown_health: bool = False
    audit_enabled: bool = True
    allow_primary_only_diagnostics: bool = False
