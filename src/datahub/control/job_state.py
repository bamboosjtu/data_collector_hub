from dataclasses import dataclass


@dataclass(frozen=True)
class FanoutClaim:
    item_id: int
    owner: str
    claimed_at: str


SUBMISSION_UNCONFIRMED = "producer_submission_unconfirmed"
