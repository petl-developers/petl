class DuplicateKeyError(Exception):
    """Raised when a key that must be unique occurs more than once.

    For example, the ``lookupone`` family of functions raises this
    in strict mode when two rows share the same key, and interval
    lookups raise it when two intervals are identical. The offending
    key is available as the ``key`` attribute.
    """

    def __init__(self, key):
        self.key = key

    def __str__(self):
        return 'duplicate key: %r' % (self.key,)


class FieldSelectionError(Exception):
    """Raised when a field selection cannot be resolved.

    This happens when a field is selected by a name that is not in
    the table header, or by an index that is outside the header.
    The unresolvable selection is available as the ``value``
    attribute.
    """

    def __init__(self, value):
        self.value = value

    def __str__(self):
        return 'selection is not a field or valid field index: %r' % (self.value,)


class ArgumentError(Exception):
    """Raised when an argument passed to a petl function is invalid.

    For example, an unsupported database object, a source opened in
    the wrong mode (reading from a write-only source or writing to
    a read-only one), or a value of an unexpected type. The
    explanatory message is available as the ``message`` attribute.
    """

    def __init__(self, message):
        self.message = message

    def __str__(self):
        return 'argument error: %s' % self.message
