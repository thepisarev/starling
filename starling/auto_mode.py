"""Exact optional Claude setup dialog recognition shared by starling and the bridge."""
from __future__ import annotations

import re


TITLE = 'Teach auto mode about your environment?'
DESCRIPTION = 'Auto mode works better when it knows your environment. Takes about a minute.'
DECLINE_LABELS = frozenset(('Not now',))
FOOTERS = frozenset((
    'Enter to select',
    'Esc to cancel',
    'Enter to select · Esc to cancel',
    'Enter to select · ↑/↓ to navigate',
    'Enter to select · ↑/↓ to navigate · Esc to cancel',
    'Enter to confirm · Esc to cancel',  # live Claude Code 2.1.326, 16.11
))
# Live 2.1.326 also offers a permanent opt-out; it changes the owner's own
# Claude configuration, so the stand never chooses it but must accept it.
KNOWN_OTHER_LABELS = frozenset(("Don't show again",))
OPTION = re.compile(r'^(?P<selected>❯\s*)?(?P<number>[1-9][0-9]*)\.\s+(?P<label>.+)$')
SEPARATOR = re.compile(r'^[─━═╭╮╰╯┌┐└┘│┃\-]+$')
SGR = re.compile(r'\x1b\[[0-9;:]*m')


def decline_auto_setup(screen: str, *, full_screen: bool) -> dict:
    """Return a fail-closed plan for one precisely recognised setup dialog.

    ``full_screen`` must attest a capture of the entire visible terminal, not
    ``current_input_text``'s cursor-bounded capture. Preserve that original
    capture in the report before using this result. ``absent`` means only this
    exact title was absent; callers must still recognise their normal composer
    before continuing. Execute each returned key separately with a pause and
    a fresh screen check, especially before Enter. Never fall back to Esc.
    """
    result = {'status': 'blocked', 'reason': '', 'title': TITLE,
              'options': [], 'selected_option': None, 'keys': ()}

    def blocked(reason):
        result['reason'] = reason
        return result

    if not full_screen:
        return blocked('A full visible-screen capture is required; cursor-bounded captures are unsafe')
    # capture-pane -e retains SGR colour/style sequences. Remove only these
    # presentation attributes for recognition; the caller retains the raw
    # capture. Cursor movement, OSC and other controls must never be interpreted
    # as visible allowlisted text.
    plain = SGR.sub('', screen)
    if any((ord(char) < 32 and char not in '\n\t') or 127 <= ord(char) <= 159
           for char in plain):
        return blocked('Unexpected non-SGR control characters in the screen capture')
    lines = [line.strip() for line in plain.splitlines()]
    starts = [index for index, line in enumerate(lines) if line == TITLE]
    if not starts:
        result.update(status='absent', reason='Exact setup dialog title is absent')
        return result
    if len(starts) != 1:
        return blocked('Ambiguous repeated setup dialog title')
    body = [line for line in lines[starts[0] + 1:] if line and not SEPARATOR.fullmatch(line)]
    # A wrapped description is permitted only when its complete words still
    # reproduce the known sentence exactly.
    description = []
    while body and not OPTION.fullmatch(body[0]):
        description.append(body.pop(0))
    if ' '.join(description) != DESCRIPTION:
        return blocked('Setup dialog description differs from the exact known text')
    options = []
    footer_started = False
    footer_index = None
    for index, line in enumerate(body):
        match = OPTION.fullmatch(line)
        if match and not footer_started:
            options.append({'number': int(match['number']), 'label': match['label'],
                            'selected': bool(match['selected'])})
        elif line in FOOTERS:
            footer_started = True
            footer_index = index
            break
        else:
            return blocked('Unknown or incomplete text in setup dialog: ' + line)
    if not footer_started:
        return blocked('Setup dialog footer is missing')
    # Only the observed empty composer and its exact status line may follow.
    # A second prompt/menu can own focus even while this old dialog stays visible.
    tail = body[footer_index + 1:]
    status = '⏵⏵ auto mode on (shift+tab to cycle) · ← for agents'
    if tail not in ([], ['❯'], ['❯', status]):
        return blocked('Unexpected text or interactive element after setup dialog footer')
    result['options'] = options
    if len(options) not in (2, 3) or [option['number'] for option in options] != list(range(1, len(options) + 1)):
        return blocked('Expected two or three complete, consecutively numbered options')
    unknown = [option['label'] for option in options
               if option['label'] != 'Yes' and option['label'] not in DECLINE_LABELS | KNOWN_OTHER_LABELS]
    if unknown:
        return blocked('Unknown setup dialog option: ' + unknown[0])
    if sum(option['selected'] for option in options) != 1:
        return blocked('Expected exactly one visible selected option')
    if sum(option['label'] == 'Yes' for option in options) != 1:
        return blocked('Affirmative option differs from exact known text Yes')
    declines = [option for option in options if option['label'] in DECLINE_LABELS]
    if len(declines) != 1:
        return blocked('No unique exact refusal option (Not now)')
    decline = declines[0]
    selected = next(index for index, option in enumerate(options) if option['selected'])
    target = options.index(decline)
    navigation = ('Down',) * (target - selected) if target >= selected else ('Up',) * (selected - target)
    result.update(status='decline', reason='Exact optional setup dialog and refusal option recognised',
                  selected_option=decline, keys=navigation + ('Enter',))
    return result
