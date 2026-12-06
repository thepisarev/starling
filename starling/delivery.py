"""Owner-visible delivery signals derived solely from the queue journal."""
from dataclasses import dataclass

from .i18n import tr

BLOCKED_CARD_ATTEMPTS = 3

# A paste Claude Code took into its own queue while busy. Its hook row comes at
# the next tool boundary, after the acknowledgment window: that is "queued", not
# an unknown outcome, until the hook settles it or this many seconds pass.
QUEUED_REASON = 'Claude Code поставил сообщение в свою очередь; оно уйдёт после текущего шага Claude.'
LATE_ACK_SECONDS = 1800


@dataclass(frozen=True)
class DeliverySignals:
    reaction: str
    receipt_text: str
    card_text: str | None = None

    @property
    def needs_card(self) -> bool:
        return self.card_text is not None


def delivery_signals(status: str, title: str, reason: str = '', *, removed: bool = False) -> DeliverySignals:
    """No I/O, clock or transcript heuristics: one outcome has one projection.

    ``delivered`` is the existing schema's accepted state; ``uncertain`` needs
    an explicit decision, while ``blocked`` can retry after the obstacle clears.
    """
    # A message kept without a recipient has no session name yet.
    receipt = tr('receipt_title', title=title) if title else tr('receipt_wait')
    if removed:
        return DeliverySignals('', tr('receipt_removed', receipt=receipt))
    if status in {'pending', 'inserting'}:
        return DeliverySignals('👀', f'👀 {receipt}')
    if status == 'delivered':
        return DeliverySignals('👌', receipt)
    if status == 'stored':
        return DeliverySignals('', tr('receipt_saved', receipt=receipt))
    if status == 'uncertain' and reason.startswith(QUEUED_REASON):
        return DeliverySignals('👀', tr('receipt_queued', receipt=receipt))
    if status in {'blocked', 'uncertain', 'failed'}:
        fallback = {
            'blocked': tr('delivery_blocked'),
            'uncertain': tr('delivery_uncertain'),
            'failed': tr('delivery_failed'),
        }[status]
        return DeliverySignals('', receipt, f'{receipt}\n{fallback}' + (f'\n{reason}' if reason else ''))
    raise ValueError(f'Unknown delivery status: {status}')
