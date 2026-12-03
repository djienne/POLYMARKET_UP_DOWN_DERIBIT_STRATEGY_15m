"""Service names and dependencies shared by the stack's operations tools."""

SERVICE_CONTAINERS = {
    "redis": "btc_pricer_15m_redis",
    "spot": "btc_pricer_15m_spot",
    "calc": "btc_pricer_15m_calc",
    "grid": "btc_pricer_15m_grid",
    "live": "btc_pricer_15m_live",
    "watchdog": "btc_pricer_15m_watchdog",
}
STACK_SERVICES = tuple(SERVICE_CONTAINERS)
STOP_SERVICES = ("watchdog", "live", "grid", "calc", "spot", "redis")
# The dashboard and docker-logs containers were removed on 2026-12-03 (user).
SERVICE_DEPENDENCIES = {
    "redis": (),
    "spot": ("redis",),
    "calc": ("redis", "spot"),
    "grid": ("redis", "spot", "calc"),
    "live": ("redis", "spot", "calc"),
    "watchdog": (),
}
