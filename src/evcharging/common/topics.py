"""Nombres de topics de Kafka."""

DRIVER_REQUESTS = "evc.driver.requests"
CP_TELEMETRY = "evc.cp.telemetry"
CP_STATUS = "evc.cp.status"


def driver_topic(driver_id: str) -> str:
    """Topic privado de cada conductor (permite ACLs por conductor)."""
    return f"evc.driver.{driver_id}.events"
