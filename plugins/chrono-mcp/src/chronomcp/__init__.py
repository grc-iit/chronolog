"""ChronoLog MCP server.

The process entry point is ``chronomcp.server:main`` (``chronolog-mcp``). This package does not
import the MCP SDK: ``chronomcp.server`` does that when the process starts. The server starts
without a running ChronoLog stack. Its tools are ``context_open``, ``context_close``,
``context_list``, ``context_status``, ``context_recall``, ``context_latest``,
``context_follow``, ``context_checkpoint``, ``context_remember``, ``context_reconcile``,
``context_search``, ``context_task_claim``, ``context_task_extend``, ``context_task_end``,
``context_tasks``, ``instance_list``, and ``instance_control``.

Version: 3.10.0
Author: IoWarp Team - Gnosis Research Center
License: BSD-2-Clause
"""

__version__ = "3.10.0"
__author__ = "IoWarp Team - Gnosis Research Center"
__email__ = "grc@illinoistech.edu"
__license__ = "BSD-2-Clause"

__all__ = [
    "__version__",
    "__author__",
    "__email__",
    "__license__",
]
