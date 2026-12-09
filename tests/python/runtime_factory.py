"""Run the same behavioral suite with an explicitly selected real executor."""
import os
import quixote as qe


def make_runtime(**kwargs):
    kwargs.setdefault("cpu_threads", 1)
    kwargs.setdefault("io_threads", 1)
    return qe.Runtime(cpu_executor=os.environ.get("QUIXOTE_TEST_CPU_EXECUTOR", "thread_pool"), **kwargs)
