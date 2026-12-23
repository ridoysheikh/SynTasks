from collections.abc import Iterable
from collections.abc import Set as AbstractSet
from typing import Any

from syntasks.abc.middleware import SynTasksMiddleware
from syntasks.exceptions import NoResultError
from syntasks.kicker import AsyncKicker
from syntasks.message import SynTasksMessage


class BaseRetryMiddleware(SynTasksMiddleware):
    """What the retry middlewares share: which failures to retry, and how often."""

    def __init__(
        self,
        default_retry_count: int = 3,
        default_retry_label: bool = False,
        no_result_on_retry: bool = True,
        types_of_exceptions: Iterable[type[BaseException]] | None = None,
    ) -> None:
        super().__init__()
        self.default_retry_count = default_retry_count
        self.default_retry_label = default_retry_label
        self.no_result_on_retry = no_result_on_retry
        self.types_of_exceptions = types_of_exceptions

    def _get_types_of_exceptions(
        self,
        message: SynTasksMessage,
    ) -> Iterable[type[BaseException]] | None:
        """
        Resolve retryable exception types for a task.

        Per-task ``types_of_exceptions`` set via the task decorator take
        precedence over the broker-wide value. Types are read from the
        registered task object, since label values are stringified when a
        message is serialized and cannot carry real exception types.

        :param message: Original task message.
        :return: Effective exception types or None.
        """
        task = self.broker.find_task(message.task_name)
        if task is not None:
            task_types = task.labels.get("types_of_exceptions")
            if task_types is not None:
                return task_types
        return self.types_of_exceptions

    def is_retry_on_error(self, message: SynTasksMessage) -> bool:
        """
        Check if retry is enabled for this task.

        Looks for `retry_on_error` label, falls back to default.

        :param message: Original task message.
        :return: True if should retry on error.
        """
        retry_on_error = message.labels.get("retry_on_error")
        if isinstance(retry_on_error, str):
            retry_on_error = retry_on_error.lower() == "true"
        if retry_on_error is None:
            retry_on_error = self.default_retry_label
        return retry_on_error

    def _is_retryable(
        self,
        message: SynTasksMessage,
        exception: BaseException,
    ) -> bool:
        types_of_exceptions = self._get_types_of_exceptions(message)
        if types_of_exceptions is not None and not isinstance(
            exception,
            tuple(types_of_exceptions),
        ):
            return False
        if isinstance(exception, NoResultError):
            return False
        return self.is_retry_on_error(message)

    def _attempts(self, message: SynTasksMessage) -> tuple[int, int]:
        """Number of this failure, and how many are allowed."""
        return (
            int(message.labels.get("_retries", 0)) + 1,
            int(message.labels.get("max_retries", self.default_retry_count)),
        )

    def _retry_kicker(
        self,
        message: SynTasksMessage,
        retries: int,
    ) -> AsyncKicker[Any, Any]:
        kicker: AsyncKicker[Any, Any] = AsyncKicker(
            task_name=message.task_name,
            broker=self.broker,
            labels=message.labels,
        )
        return kicker.with_task_id(message.task_id).with_labels(_retries=retries)

    @classmethod
    def task_only_labels(cls) -> AbstractSet[str]:
        """
        Adds ``types_of_exceptions`` to the set of task-only labels.

        Per-task ``types_of_exceptions`` set via the task decorator is read
        from the registered task object and cannot be properly serialized.
        """
        return super().task_only_labels() | {"types_of_exceptions"}
