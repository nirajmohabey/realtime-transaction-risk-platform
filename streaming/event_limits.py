"""Input bounds evaluated as Spark SQL column expressions before watermarking."""


def valid_event(amount, event_seconds, received_seconds, limits):
    """Accept Spark columns or scalar seconds. SQL filters discard NULL predicates."""
    if amount is None or event_seconds is None or received_seconds is None:
        return False
    return (
        (amount >= 0)
        & (amount <= limits["max_amount"])
        & (event_seconds >= received_seconds - limits["max_age_seconds"])
        & (event_seconds <= received_seconds + limits["max_lead_seconds"])
    )
