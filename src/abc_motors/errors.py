"""Exception types that keep DATA problems apart from INFRASTRUCTURE problems.

* ``SourceDataError``      - the delivered file itself is bad (blank/duplicate header, unparsable JSON ...).
                              The file is recorded as CORRUPT; the batch can still be inspected.
* ``OperationalError``     - the platform failed (S3 AccessDenied, network, Spark, write failure ...).
                              The stage FAILS and nothing downstream (Silver) may run.
* ``BatchIncompleteError`` - a required source file of the batch is missing / empty / failed.
"""


class SourceDataError(ValueError):
    """A source file is unusable because of its content (data-quality problem)."""


class OperationalError(RuntimeError):
    """Infrastructure / platform failure - never to be reported as bad data."""


class BronzeOperationalError(OperationalError):
    """Bronze could not read or publish a file for operational reasons."""


class BatchIncompleteError(RuntimeError):
    """The batch does not contain every source required by its contract."""
