from petl import comparison, config, errors, io, transform, util
from petl.comparison import Comparable
from petl.errors import *
from petl.io import *
from petl.transform import *
from petl.util import *
from petl.version import version as __version__

# TODO: Remove unintentionally exported submodules before v2.0.0. Add __all__ re-exports.

# petl.io and petl.util both expose a `base` submodule via wildcard imports.
# Pin petl.base to petl.io.base so I/O helpers (e.g. fromcolumns) stay reachable
# regardless of import order (util is imported last above).
base = io.base
