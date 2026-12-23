"""What units need in memory: estimates corrected by measurements (DESIGN.md, 7.5).

Measurements are kept per *key*: units that are expected to behave alike. That is the row's
group if it has one; else the row itself, or, for rows of one item, all of those together.
"""
from __future__ import annotations

from .folder import STEP, RowSpec

UNKNOWN = 3.0           # reserve this times an estimate while nothing comparable was measured
SPARE = 1.1             # reserve this times what was measured
STEP_KEY = 'done()'     # done steps of all rows (no estimate can be given for them)
STEP_GB = 1.0           # for a done step, before one was measured
FLOOR_GB = 0.25         # smaller estimates count as this: a worker takes some memory anyway, and
                        # a tiny estimate would make the ratio of its whole group huge
NEVER = float('inf')    # nothing is known: only with nothing else running


def estimate(row: RowSpec, index: int) -> float | None:
    gb = None if index == STEP else row.items[index].get('mem_gb')
    return max(gb, FLOOR_GB) if gb else None


def key_of(row: RowSpec, index: int) -> str:
    if index == STEP:
        return STEP_KEY
    if row.group is not None:
        return 'group ' + row.group
    return 'row ' + row.name if len(row) > 1 else 'single items'


class Needs:
    """Measurements so far: {key: {ratio, model, peak, cost, seen, high}}, all maxima:
      ratio   measured peak / estimate (mem_gb), also of units still running
      model   estimate of a unit measured to its end
      peak    peak of a unit measured to its end (GB)
      cost    cost of a unit measured to its end
      seen    peak so far of a unit watched for a while (GB)
      high    peak so far of any unit (GB): no estimate, but others may take as much"""

    def __init__(self):
        self.of: dict[str, dict] = {}

    def merge(self, other: dict) -> None:
        for key, m in (other or {}).items():
            mine = self.of.setdefault(key, {})
            for k, v in m.items():
                mine[k] = max(mine.get(k, 0.0), v)

    def measure(self, row: RowSpec, index: int, peak: float, finished: bool,
                watched: bool = False) -> None:
        if peak <= 0:
            return
        item = {} if index == STEP else row.items[index]
        m, model = {}, estimate(row, index)
        if model:
            m['ratio'] = peak / model
        if finished:
            m.update(peak=peak, cost=item.get('cost', 1.0), model=model or 0.0)
        else:
            m['high'] = peak
            if watched:
                m['seen'] = peak
        if m:
            self.merge({key_of(row, index): {k: round(v, 4) for k, v in m.items()}})

    def known(self, row: RowSpec, index: int) -> bool:
        """Whether a unit like this one was measured to its end: not one with much less
        work (memory often grows along a unit) or a much smaller estimate."""
        m = self.of.get(key_of(row, index), {})
        if not m.get('peak'):
            return False
        if index == STEP:
            return True
        item = row.items[index]
        return item.get('cost', 1.0) <= 2 * m['cost'] and \
            (estimate(row, index) or 0.0) <= 1.5 * (m['model'] or NEVER)

    def need(self, row: RowSpec, index: int) -> float:
        """GB to reserve for a unit; NEVER if nothing at all is known."""
        m = self.of.get(key_of(row, index), {})
        if index == STEP:
            return max(STEP_GB, SPARE * m.get('peak', 0.0))
        known, model = self.known(row, index), estimate(row, index)
        if model:
            factor = SPARE * m.get('ratio', 0.0)
            return model * (factor if known else max(UNKNOWN, factor))
        if known:
            return SPARE * max(m['peak'], m.get('high', 0.0))
        guess = max(m.get('peak', 0.0), m.get('seen', 0.0))
        return UNKNOWN * guess if guess else NEVER

    def likely(self, row: RowSpec, index: int) -> float:
        """The best guess, without reserves (0 if there is none): to tell units that can
        never fit on a server."""
        m, model = self.of.get(key_of(row, index), {}), estimate(row, index)
        if not model:
            return 0.0
        return model * m['ratio'] if self.known(row, index) and m.get('ratio') else model
