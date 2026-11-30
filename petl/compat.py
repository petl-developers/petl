from __future__ import absolute_import, print_function, division

import pickle
import sys

from decimal import Decimal
from functools import reduce
from io import StringIO, BytesIO
from urllib.request import urlopen


# TODO: Aliases retained to limit call-site churn; removal deferred to a later change.
maketrans = str.maketrans
string_types = str,
integer_types = int,
numeric_types = bool, int, float, Decimal
text_type = str
binary_type = bytes
maxint = sys.maxsize
next = next
callable = callable
