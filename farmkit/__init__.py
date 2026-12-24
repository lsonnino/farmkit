"""farmkit: run one piece of work over many inputs, on many servers that share only a folder.

    from farmkit import Farm, FarmWorker

    class Worker(FarmWorker):
        def run(self, item) -> int:
            ...                     # one unit of work; 0 = done, 1 = error
            return 0

    farm = Farm.create('/shared/myfarm', inputs=[...], worker=Worker)
    farm.run(Worker)                # on every server: Farm('/shared/myfarm').run(Worker)
    Farm('/shared/myfarm').check()  # anywhere

or, for commands, without any Python: see ``farmkit --help``.

See DESIGN.md for the design, docs/ for the reference.
"""
__version__ = '0.1.0.dev0'
PROTOCOL = 3        # version of the folder layout and claim rules; servers must agree

from .fs import atomic_open                     # noqa: E402
from .folder import Item, Row                   # noqa: E402
from .worker import DoneRow, FarmWorker                  # noqa: E402
from .away import Adopted                       # noqa: E402
from .command import CheckedCommand, Command    # noqa: E402
from .farm import Farm, RunResult               # noqa: E402

__all__ = ['Adopted', 'CheckedCommand', 'Command', 'DoneRow', 'Farm', 'FarmWorker', 'Item', 'Row', 'RunResult',
           'atomic_open', '__version__', 'PROTOCOL']
