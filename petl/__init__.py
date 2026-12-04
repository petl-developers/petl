from petl import comparison, config, errors, io, transform, util
from petl.comparison import Comparable
from petl.errors import *

# Keep petl.util before petl.io: both packages have a `base` submodule, and the
# last wildcard import decides which of them is exposed as `petl.base`.
from petl.util import *
from petl.io import *
from petl.transform import *
from petl.version import version as __version__
