import logging
from decimal import Decimal
import time
from typing import Literal
import concurrent
import requests as rq
from functools import wraps

from flask import current_app
from werkzeug.routing import BaseConverter
import requests

from .config import config, get_contract_address
from .logging import logger


def _is_insufficient_funds(exc: BaseException) -> bool:
    message = getattr(exc, "message", None)
    text = str(exc) if not message else f"{message} {exc}"
    return "insufficient funds" in text.lower()


def estimate_value_transfer_gas(w3, from_addr, to_addr, value_wei) -> int:
    """Gas for a native transfer of ``value_wei`` from ``from_addr`` to ``to_addr``.

    A zero-value estimate is not used. After Glamsterdam (EIP-2780 / EIP-8037)
    a value-0 call can cost 15,000 gas, while any positive value needs at least
    21,000, and the first transfer into an empty account adds the account-creation
    cost. The node is asked for the real value and destination. If that
    simulation is rejected because value plus gas exceeds the balance, the same
    destination is retried with 1 wei, which still selects the value-transfer
    schedule. Any other failure is raised unchanged.
    """
    value_wei = int(value_wei)

    def _estimate(amount: int) -> int:
        return int(
            w3.eth.estimate_gas(
                {
                    "from": w3.toChecksumAddress(from_addr),
                    "to": w3.toChecksumAddress(to_addr),
                    "value": amount,
                }
            )
        )

    if value_wei > 1:
        try:
            return _estimate(value_wei)
        except Exception as exc:
            if not _is_insufficient_funds(exc):
                raise
            logger.warning(
                "Gas estimate for %s wei from %s to %s failed (%s); retrying with 1 wei",
                value_wei,
                from_addr,
                to_addr,
                exc,
            )
    return _estimate(1)


class DecimalConverter(BaseConverter):

    def to_python(self, value):
        return Decimal(value)

    def to_url(self, value):
        return BaseConverter.to_url(value)


def skip_if_running(f):
    task_name = f'{f.__module__}.{f.__name__}'

    @wraps(f)
    def wrapped(self, *args, **kwargs):
        workers = self.app.control.inspect().active()

        for worker, tasks in workers.items():
            for task in tasks:
                if (task_name == task['name'] and
                        tuple(args) == tuple(task['args']) and
                        kwargs == task['kwargs'] and
                        self.request.id != task['id']):
                    logger.debug(f'task {task_name} ({args}, {kwargs}) is running on {worker}, skipping')

                    return None
        logger.debug(f'task {task_name} ({args}, {kwargs}) is allowed to run')
        return f(self, *args, **kwargs)

    return wrapped
