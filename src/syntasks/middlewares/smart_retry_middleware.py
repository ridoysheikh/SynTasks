import random
from collections.abc import Iterable
from logging import getLogger
from typing import Any

from syntasks.exceptions import NoResultError
from syntasks.kicker import AsyncKicker
from syntasks.message import SynTasksMessage
from syntasks.middlewares._retry import BaseRetryMiddleware
from syntasks.result import SynTasksResult

__all__ = ("SmartRetryMiddleware",)

_logger = getLogger("syntasks.smart_retry_middleware")


class SmartRetryMiddleware(BaseRetryMiddleware):
    """Middleware to retry tasks delays.

    This middleware retries failed tasks with support for:
    - max retries
    - delay
    - jitter
    - exponential backoff
    """

    def __init__(
        self,
        default_retry_count: int = 3,
        default_retry_label: bool = False,
        no_result_on_retry: bool = True,
        default_delay: float = 5,
        use_jitter: bool = False,
        use_delay_exponent: bool = False,
        max_delay_exponent: float = 60,
        types_of_exceptions: Iterable[type[BaseException]] | None = None,
    ) -> None:
        """
        Initialize retry middleware.

        :param default_retry_count: Default max retries if not specified.
        :param default_retry_label: Whether to retry tasks by default.
        :param no_result_on_retry: Replace result with NoResultError on retry.
        :param default_delay: Delay in seconds before retrying.
        :param use_jitter: Add random jitter to retry delay.
        :param use_delay_exponent: Apply exponential backoff to delay.
        :param max_delay_exponent: Maximum allowed delay when using backoff.
        :param types_of_exceptions: Types of exceptions to retry from.
        """
        super().__init__(
            default_retry_count=default_retry_count,
            default_retry_label=default_retry_label,
            no_result_on_retry=no_result_on_retry,
            types_of_exceptions=types_of_exceptions,
        )
        self.default_delay = default_delay
        self.use_jitter = use_jitter
        self.use_delay_exponent = use_delay_exponent
        self.max_delay_exponent = max_delay_exponent

    def make_delay(self, message: SynTasksMessage, retries: int) -> float:
        """
        Calculate retry delay.

        Includes jitter and exponential backoff if enabled.

        :param message: Task message.
        :param retries: Current retry count.
        :return: Delay in seconds.
        """
        delay = float(message.labels.get("delay", self.default_delay))
        if self.use_delay_exponent:
            delay = min(delay * retries, self.max_delay_exponent)

        if self.use_jitter:
            delay += random.random()  # noqa: S311

        return delay

    async def on_send(
        self,
        kicker: AsyncKicker[Any, Any],
        message: SynTasksMessage,
        delay: float,
    ) -> None:
        """Send the task again after ``delay`` (the broker's ``delay`` label)."""
        await kicker.with_labels(delay=delay).kiq(*message.args, **message.kwargs)

    async def on_error(
        self,
        message: SynTasksMessage,
        result: SynTasksResult[Any],
        exception: BaseException,
    ) -> None:
        """
        Retry on error.

        If an error is raised during task execution,
        this middleware schedules the task to be retried
        after a calculated delay.

        :param message: Message that caused the error.
        :param result: Execution result.
        :param exception: Caught exception.
        """
        if not self._is_retryable(message, exception):
            return

        retries, max_retries = self._attempts(message)

        if retries < max_retries:
            delay = self.make_delay(message, retries)

            _logger.info(
                "Task %s failed. Retrying %d/%d in %.2f seconds.",
                message.task_name,
                retries,
                max_retries,
                delay,
            )

            kicker = self._retry_kicker(message, retries)
            await self.on_send(kicker, message, delay)

            if self.no_result_on_retry:
                result.error = NoResultError()

        else:
            _logger.warning(
                "Task '%s' invocation failed. Maximum retries count is reached.",
                message.task_name,
            )
