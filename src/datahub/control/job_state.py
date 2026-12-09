from dataclasses import dataclass


@dataclass(frozen=True)
class FanoutClaim:
    item_id: int
    owner: str
    claimed_at: str


SUBMISSION_UNCONFIRMED = "producer_submission_unconfirmed"


_PHASE_BY_STATUS = {
    "triggering": "pending",
    "accepted": "dispatched",
    "running": "collecting",
    "succeeded": "succeeded",
    "partial": "partial",
    "failed": "failed",
    "cancelled": "cancelled",
}
_ACTIVE_PHASES = ("pending", "dispatched", "collecting", "ingesting")
_TERMINAL_PHASES = frozenset({"succeeded", "partial", "failed", "cancelled"})


def advance_attempt_phase(current: str | None, status: str, *, batch_committed: bool = False) -> str | None:
    if current in _TERMINAL_PHASES:
        return current
    observed = "ingesting" if batch_committed else _PHASE_BY_STATUS.get(status)
    if observed is None:
        return current
    if current in _ACTIVE_PHASES and observed in _ACTIVE_PHASES:
        return max((current, observed), key=_ACTIVE_PHASES.index)
    return observed
