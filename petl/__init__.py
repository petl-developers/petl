from petl import comparison, config, errors, io, transform, util
from petl.comparison import Comparable
from petl.errors import *
# NB: the order of these wildcard imports matters: both petl.util and
# petl.io expose a `base` submodule and the last import wins, so util
# must stay before io for petl.base to be petl.io.base (see #893).
from petl.util import *
from petl.io import *
from petl.transform import *
from petl.version import version as __version__
