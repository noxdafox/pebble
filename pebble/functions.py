# This file is part of Pebble.
# Copyright (c) 2013-2026, Matteo Cafasso

# Pebble is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License
# as published by the Free Software Foundation,
# either version 3 of the License, or (at your option) any later version.

# Pebble is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Lesser General Public License for more details.

# You should have received a copy of the GNU Lesser General Public License
# along with Pebble.  If not, see <http://www.gnu.org/licenses/>.

import threading

from time import time
from queue import Queue
from types import MethodType
from typing import Callable, Iterable


def waitforqueues(
    queues: Iterable[Queue], timeout: float | None = None
) -> Iterable[Queue]:
    """Waits for one or more *Queue* to be ready or until *timeout* expires.

    *queues* is a list containing one or more *queue.Queue* objects.
    If *timeout* is not None the function will block
    for the specified amount of seconds.

    The function returns a list containing the ready *Queues*.

    """
    event: threading.Event = threading.Event()

    prepare_queues(queues, event)
    try:
        wait_queues(queues, event, timeout)
    finally:
        reset_queues(queues, event)

    return filter(lambda q: not q.empty(), queues)


def prepare_queues(queues: Iterable[Queue], event: threading.Event):
    """Replaces queue._put() method in order to notify the waiting Events.

    Queues can be waited by multiple threads: the first one replaces the method.

    """
    for queue in queues:
        with queue.mutex:
            if not hasattr(queue, "_pebble_events"):
                queue._pebble_events = []  # type: ignore[attr-defined]
                queue._pebble_old_method = queue._put  # type: ignore[attr-defined]
                queue._put = MethodType(new_method, queue)  # type: ignore[method-assign]
            queue._pebble_events.append(event)  # type: ignore[attr-defined]


def wait_queues(queues: Iterable[Queue], event: threading.Event, timeout: float | None):
    if not any(map(lambda q: not q.empty(), queues)):
        event.wait(timeout)


def reset_queues(queues: Iterable[Queue], event: threading.Event):
    """Resets original queue._put() method once no thread is waiting."""
    for queue in queues:
        with queue.mutex:
            queue._pebble_events.remove(event)  # type: ignore[attr-defined]
            if not queue._pebble_events:  # type: ignore[attr-defined]
                queue._put = queue._pebble_old_method  # type: ignore[attr-defined, method-assign]
                delattr(queue, "_pebble_old_method")
                delattr(queue, "_pebble_events")


def waitforthreads(
    threads: Iterable[threading.Thread], timeout: float | None = None
) -> Iterable[threading.Thread]:
    """Waits for one or more *Thread* to exit or until *timeout* expires.

    .. note::

       Expired *Threads* are not joined by *waitforthreads*.

    *threads* is a list containing one or more *threading.Thread* objects.
    If *timeout* is not None the function will block
    for the specified amount of seconds.

    The function returns a list containing the ready *Threads*.

    """
    old_get_ident: Callable = lambda *args: 0
    event: threading.Event = threading.Event()

    def new_get_ident(*args) -> int:
        retval: int = old_get_ident(*args)
        event.set()

        return retval

    old_get_ident = prepare_threads(new_get_ident)
    try:
        wait_threads(threads, event, timeout)
    finally:
        reset_threads(old_get_ident)

    return filter(lambda t: not t.is_alive(), threads)


def prepare_threads(new_get_ident: Callable) -> Callable:
    """Replaces threading.get_ident() function in order to notify
    the waiting Condition."""
    with threading._active_limbo_lock:  # type: ignore[attr-defined]
        old_get_ident: Callable = threading.get_ident
        threading.get_ident = new_get_ident

        return old_get_ident


def wait_threads(
    threads: Iterable[threading.Thread], event: threading.Event, timeout: float | None
):
    timestamp: float = time()

    while not any(map(lambda t: not t.is_alive(), threads)):
        if timeout is None:
            event.wait()
        elif timeout - (time() - timestamp) > 0:
            event.wait(timeout - (time() - timestamp))
        else:
            return


def reset_threads(old_function: Callable):
    """Resets original threading.get_ident() function."""
    with threading._active_limbo_lock:  # type: ignore[attr-defined]
        threading.get_ident = old_function


def new_method(self, *args):
    self._pebble_old_method(*args)
    for event in self._pebble_events:
        event.set()
