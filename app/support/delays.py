from app.config import settings


def classify_delay(order: dict, now, expired_offers: int) -> tuple[str, int]:
    status = order["status"]
    payment_status = order["payment_status"]
    created_at = order["created_at"]
    accepted_at = order.get("accepted_at")
    ready_at = order.get("ready_at")
    rider_id = order.get("rider_id")

    def seconds_since(ts) -> float:
        if ts is None:
            return 0.0
        return max(0.0, (now - ts).total_seconds())

    def minutes_since(ts) -> int:
        return int(seconds_since(ts) // 60)

    # First match wins, in the order listed in BLUEPRINT.md section 6.
    if status == "PLACED" and payment_status == "PENDING":
        return "PAYMENT_PENDING", minutes_since(created_at)

    if status == "PLACED" and payment_status == "PAID" and seconds_since(created_at) > 180:
        return "RESTAURANT_SLOW", minutes_since(created_at)

    if status == "ACCEPTED" and accepted_at is not None:
        if seconds_since(accepted_at) > settings.prep_time_min * 60:
            return "RESTAURANT_SLOW", minutes_since(accepted_at)

    if status == "READY" and rider_id is None and expired_offers >= 2:
        return "OFFERS_TIMING_OUT", minutes_since(ready_at)

    if status == "READY" and rider_id is None and seconds_since(ready_at) > 60:
        return "NO_RIDER_AVAILABLE", minutes_since(ready_at)

    if (
        rider_id is not None
        and status in ("READY", "PICKED_UP")
        and seconds_since(ready_at) > 1800
    ):
        return "IN_TRANSIT_SLOW", minutes_since(ready_at)

    return "ON_TIME", 0
