import builtins
from decimal import Decimal
from fractions import Fraction

string_types = str,
integer_types = int,
numeric_types = bool, int, float, Decimal, Fraction
text_type = str
binary_type = bytes

# frictionless imports ``next`` and ``text_type`` from here at module level
# (frictionless/steps/field/field_merge.py and field_pack.py) and accepts
# any petl>=1.6, so keep these names importable.
next = builtins.next
