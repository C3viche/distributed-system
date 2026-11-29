"""The real LFD, but a relaunched server starts in the background, not a Terminal window.

Run with the same arguments as the LFD: python -m headless_lfd --id LFD2
"""

import functools
import subprocess

from distributed_system.lfd import lfd


def launch_in_background(command: str, workdir: str) -> "subprocess.Popen[bytes]":
    """Run the relaunch command with no window; tests read the server's log file instead."""
    return subprocess.Popen(
        ["bash", "-c", command],
        cwd=workdir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )


if __name__ == "__main__":
    lfd.LocalFaultDetector = functools.partial(  # type: ignore[misc]
        lfd.LocalFaultDetector, launcher=launch_in_background
    )
    lfd.main()
