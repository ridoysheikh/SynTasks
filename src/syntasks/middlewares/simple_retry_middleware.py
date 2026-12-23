from logging import getLogger
from typing import Any

from syntasks.exceptions import NoResultError
from syntasks.message import SynTasksMessage
from syntasks.middlewares._retry import BaseRetryMiddleware
from syntasks.result import SynTasksResult

logger = getLogger("syntasks.retry_middleware")


class SimpleRetryMiddleware(BaseRetryMiddleware):
    """Middleware to add retries."""

    async def on_error(
        self,
        message: SynTasksMessage,
        result: SynTasksResult[Any],
        exception: BaseException,
    ) -> None:
        """
        Send the failed task again, at once.

        :param message: Message that caused the error.
        :param result: execution result.
        :param exception: found exception.
        """
        if not self._is_retryable(message, exception):
            return

        retries, max_retries = self._attempts(message)
        kicker = self._retry_kicker(message, retries)

        if retries < max_retries:
            logger.info(
                "Task '%s' invocation failed. Retrying.",
                message.task_name,
            )
            await kicker.kiq(*message.args, **message.kwargs)

            if self.no_result_on_retry:
                result.error = NoResultError()

        else:
            logger.warning(
                "Task '%s' invocation failed. Maximum retries count is reached.",
                message.task_name,
            )
