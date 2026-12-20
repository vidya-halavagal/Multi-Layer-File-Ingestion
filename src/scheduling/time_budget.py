"""Time budget for one polling round.

Tracks how long a round has been running and whether its
processing budget is used up.
"""

import math
import time
from typing import Callable, Any

class TimeBudget:
    """Manage the execution time budget for one ingestion round."""

    def __init__(
        self,
        budget_minutes: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """
        Initialize the execution budget and record the start time.

        Args:
            budget_minutes: Maximum execution time in minutes.
            clock: Function used to measure elapsed time.

        Raises:
            TypeError: If budget_minutes is not an integer or float.
            ValueError: If budget_minutes is not positive and finite.
        """

        # Reject booleans and values other than int or float.
        if isinstance(budget_minutes, bool) or not isinstance(
            budget_minutes, (int, float)
        ):
            raise TypeError("budget_minutes must be an integer or float")

        # Reject zero, negative and non-finite values.
        if not math.isfinite(budget_minutes) or budget_minutes <= 0:
            raise ValueError("budget_minutes must be a positive finite number")

        # Convert the execution budget from minutes to seconds.
        self.budget_seconds = budget_minutes * 60

        self._clock = clock

        # Capture the ingestion round's starting time.
        self._start_time = self._clock()

    @classmethod
    def from_settings(cls, settings: dict[str, Any]) -> "TimeBudget":
        """
        Create a TimeBudget object using application settings.

        Args:
            settings: Dictionary containing execution_budget_minutes.

        Returns:
            A TimeBudget whose clock has just started.
        """
        return cls(budget_minutes=settings["execution_budget_minutes"])

    def elapsed_seconds(self) -> float:
        """Return the seconds passed since the round started."""
        return self._clock() - self._start_time

    def has_time_left(self) -> bool:
        """Return True while the processing budget is not used up."""
        return self.elapsed_seconds() < self.budget_seconds