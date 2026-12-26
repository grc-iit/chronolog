"""Run bounded subprocesses for the demo and make one blocking HTTP request."""

import asyncio
from io import TextIOWrapper
import os
import signal
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen


async def _reap(launch):
    try:
        process = await launch
    except OSError:
        return  # No child was started.
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    await process.communicate()


async def command(argv, timeout, *, payload=None, capture=False, cwd=None, env=None, stdout=None):
    """Wait for the command, or reap it and its process group on timeout."""
    pipe = asyncio.subprocess.PIPE
    launch = asyncio.create_task(asyncio.create_subprocess_exec(
        *argv, start_new_session=True,
        stdin=pipe if payload is not None else asyncio.subprocess.DEVNULL,
        stdout=pipe if capture and stdout is None else stdout, stderr=pipe if capture else None, cwd=cwd, env=env,
    ))
    try:
        # Keep the process handle if cancellation arrives during launch.
        process = await asyncio.shield(launch)
        stdout, stderr = await asyncio.wait_for(process.communicate(payload), timeout)
    except (asyncio.TimeoutError, asyncio.CancelledError) as error:
        # Another cancellation must not interrupt recovery of the handle or reaping.
        cleanup = asyncio.create_task(_reap(launch))
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError as interruption:
                error = interruption
        cleanup.result()
        raise error
    return process.returncode, stdout, stderr


def _post(url):
    # The parent enforces a total deadline even if DNS or a response body stalls.
    request = Request(url, data=sys.stdin.buffer.read(), headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(request) as reply:
            sys.stdout.buffer.write(reply.read())
    except HTTPError as error:
        with TextIOWrapper(error, encoding="utf-8", errors="replace", newline="") as stream:
            body = stream.read(2000)
        sys.exit(f"{error}\n{body}" if body else str(error))
    except (OSError, ValueError) as error:
        sys.exit(str(error))


if __name__ == "__main__":
    _post(sys.argv[1])
