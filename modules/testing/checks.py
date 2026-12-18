"""Small, runtime-independent reconciliation assertions."""
from decimal import Decimal


def same_total(actual, expected):
    # Keep NULL distinct from zero. Never compare money via floating point.
    if actual is None or expected is None:
        return actual is None and expected is None
    return Decimal(str(actual)) == Decimal(str(expected))


def copy_count_checks(counts, expected_sources):
    """Validate ADF Copy activity counters supplied from a particular master run."""
    if not isinstance(counts, dict) or set(counts) != set(expected_sources):
        raise ValueError("ADF copy counts must include exactly the selected sources")
    results = []
    for source in sorted(counts):
        values = counts[source]
        if not isinstance(values, dict):
            raise ValueError("Each source must have an ADF Copy output object")
        for key in ("rowsRead", "rowsCopied"):
            if type(values.get(key)) is not int or values[key] < 0:
                raise ValueError("ADF rowsRead and rowsCopied must be nonnegative integers")
        skipped = values.get("rowsSkipped", 0)
        if type(skipped) is not int or skipped < 0:
            raise ValueError("ADF rowsSkipped must be a nonnegative integer")
        results.append((source, "adf_rows_copied", values["rowsCopied"], values["rowsRead"]))
        results.append((source, "adf_rows_skipped", skipped, 0))
    return results
