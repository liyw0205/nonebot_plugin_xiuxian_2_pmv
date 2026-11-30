'This owner declares no job.\n\nSessions are reaped when their child process exits, when the session descriptor\nbreaks, and during shutdown; an expired authorization window only makes the next\nrequest fail the page-level check, it does not close a live shell.  The shutdown\nhook stays in the legacy layer\n(``adapters/web/system.py:182`` reached via ``bootstrap/legacy.py:36``)\nbecause a scheduled sweep could not reach a process-local session store anyway.\n'

JOBS = ()

__all__ = ["JOBS"]
