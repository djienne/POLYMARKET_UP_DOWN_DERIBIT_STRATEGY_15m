"""Utility modules."""

# fit_stats has no dependencies on models, safe to import at module level
from .fit_stats import FitStats, calculate_fit_stats, calculate_iv_error_stats

# Time parsing utilities
from .time_parser import (
    parse_datetime_with_timezone,
    calculate_ttm_to_target,
    format_target_time,
    TimeParseError,
)


__all__ = [
    "FitStats",
    "calculate_fit_stats",
    "calculate_iv_error_stats",
    "parse_datetime_with_timezone",
    "calculate_ttm_to_target",
    "format_target_time",
    "TimeParseError",
]
