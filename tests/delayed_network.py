"""Relay TCP links with a delay, so a localhost run behaves like separate laptops.

A test hands a process the relay's port instead of the real one. Bytes in each
direction arrive `delay` seconds late, in order, and a close arrives late too.
"""

import asyncio
import threading
from collections.abc import Callable

Delay = Callable[[], float]


class DelayedNetwork:
    """Owns every relay for one test, on a background event loop."""

    def __init__(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._servers: list[asyncio.Server] = []
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()

    def link(self, target_port: int, there: Delay, back: Delay) -> int:
        """Open a relay in front of target_port.

        Args:
            target_port: The real localhost port the far process listens on.
            there: Seconds each chunk takes from the caller to the target.
            back: Seconds each chunk takes from the target back to the caller.

        Returns:
            The port to give the calling process in place of target_port.
        """
        opening = asyncio.run_coroutine_threadsafe(self._open(target_port, there, back), self._loop)
        return opening.result(timeout=5)

    def close(self) -> None:
        """Stop relaying and drop every connection."""

        async def shutdown() -> None:
            for server in self._servers:
                server.close()
            for task in asyncio.all_tasks():
                if task is not asyncio.current_task():
                    task.cancel()

        asyncio.run_coroutine_threadsafe(shutdown(), self._loop).result(timeout=5)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=5)

    async def _open(self, target_port: int, there: Delay, back: Delay) -> int:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                far_reader, far_writer = await asyncio.open_connection("127.0.0.1", target_port)
            except OSError:
                # nobody is listening: reset, the closest thing to "connection refused"
                writer.transport.abort()
                return
            pumps = [
                asyncio.create_task(self._pump(reader, far_writer, there)),
                asyncio.create_task(self._pump(far_reader, writer, back)),
            ]
            try:
                # one side closing ends the connection for both, like a dead process
                await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for pump in pumps:
                    pump.cancel()
                writer.close()
                far_writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        self._servers.append(server)
        return server.sockets[0].getsockname()[1]

    @staticmethod
    async def _pump(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter, delay: Delay
    ) -> None:
        """Forward one direction, each chunk `delay()` seconds after it was read."""
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[tuple[float, bytes]] = asyncio.Queue()
        last_due = 0.0

        def enqueue(data: bytes) -> None:
            nonlocal last_due
            # never deliver out of order within one connection
            last_due = max(last_due, loop.time() + delay())
            queue.put_nowait((last_due, data))

        async def read() -> None:
            try:
                while data := await reader.read(65536):
                    enqueue(data)
            except OSError:
                pass
            enqueue(b"")  # the close travels with the same delay

        reading = asyncio.create_task(read())
        try:
            while True:
                due, data = await queue.get()
                await asyncio.sleep(max(0.0, due - loop.time()))
                if not data:
                    return
                writer.write(data)
                await writer.drain()
        except OSError:
            return
        finally:
            reading.cancel()
