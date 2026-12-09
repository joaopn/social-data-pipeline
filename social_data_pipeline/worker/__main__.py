"""Run the GPU worker: `python -m social_data_pipeline.worker <its folder>`, with its settings in the environment (see `run`); works until SIGTERM or SIGINT, then returns 0."""

import os
import signal
import sys
import threading

from social_data_pipeline.worker import run


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print("usage: python -m social_data_pipeline.worker <shared folder>/.sdp-workers/<name>", file=sys.stderr)
        return 2
    stop = threading.Event()
    # As the first process of a container the worker gets no default action for SIGTERM: without a handler `docker stop` would wait for its grace time and kill it.
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    return run.main(args[0], os.environ, stop)


if __name__ == "__main__":
    sys.exit(main())
