"""Manage the timing of recurring ingestion rounds."""

import math
import time
from typing import Callable


class PollScheduler:
    """Manage the timing of recurring ingestion rounds."""

    def __init__(
        self,
        interval_minutes: float,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        """
        Initialize the polling scheduler.

        Args:
            interval_minutes: Time interval between ingestion rounds.
            clock: Function used to retrieve the current monotonic time.
            sleeper: Function used to pause execution for a given duration.

        Raises:
            TypeError: If interval_minutes is not an integer or float.
            ValueError: If interval_minutes is not positive and finite.
        """
        # Reject booleans and values other than integers or floats.
        if isinstance(interval_minutes, bool) or not isinstance(
            interval_minutes, (int, float)
        ):
            raise TypeError("interval_minutes must be an integer or float")

        # Reject zero, negative and non-finite polling intervals.
        if interval_minutes <= 0 or not math.isfinite(interval_minutes):
            raise ValueError("interval_minutes must be a positive finite number")

        # Store the polling interval in minutes and convert it into seconds.
        self.interval_minutes = interval_minutes
        self.interval_seconds = self.interval_minutes * 60

        # Store the injected clock and sleeper functions.
        self._clock = clock
        self._sleeper = sleeper

        # Record the initial scheduled start time.
        self._next_run_time = self._clock()

    def schedule_next_run(self) -> None:
        """Move the next run to the next upcoming slot, skipping missed ones."""
        # Move the scheduled time forward by one interval.
        self._next_run_time += self.interval_seconds

        # Read the current time once.
        now = self._clock()

        # If the scheduled time is still in the past, keep moving it forward.
        while self._next_run_time < now:
            self._next_run_time += self.interval_seconds

    def wait_until_next_run(self) -> None:
        """Wait until the next scheduled ingestion round."""
        # Calculate how much time remains until the scheduled run.
        current_time = self._clock()
        remaining_seconds = self._next_run_time - current_time

        # Sleep only if the scheduled time has not already passed.
        if remaining_seconds > 0:
            self._sleeper(remaining_seconds)
