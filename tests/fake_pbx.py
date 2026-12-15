"""siphon-pbx's voice-session routes on loopback, for the tests that talk to the PBX.

Brief, report, transfer, ready, recording stop, originate and destinations.

Scripted per test and recording every request, headers and body included, so a test can check what
the bot sent as well as what it made of the answer. The `pbx` fixture in `conftest.py` serves it.
"""

import asyncio
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer

from pbx_fixtures import (
    BRIEF_MENU,
    DESTINATIONS_EACH_KIND,
    ORIGINATE_PLACED,
    RECORDING_STOPPED,
    TRANSFER_COMPLETED,
)


class FakePbx:
    """siphon-pbx's voice routes, scripted per test and recording every request."""

    def __init__(self) -> None:
        """Answer with `BRIEF_MENU` and take every report, until a test says otherwise."""
        self.brief_status = 200
        self.brief_body: bytes = BRIEF_MENU
        self.report_status = 204
        self.transfer_status = 200
        self.transfer_body: bytes = TRANSFER_COMPLETED
        # Set to hold every transfer until released; `transfer_arrived` says one is held.
        self.transfer_hold: asyncio.Event | None = None
        self.transfer_arrived = asyncio.Event()
        self.ready_status = 204
        self.ready_body: bytes = b""
        self.recording_stop_status = 200
        self.recording_stop_body: bytes = RECORDING_STOPPED
        self.originate_status = 202
        self.originate_body: bytes = ORIGINATE_PLACED
        self.originate_retry_after: str | None = None
        self.destinations_status = 200
        self.destinations_body: bytes = DESTINATIONS_EACH_KIND
        self.delay = 0.0
        self.requests: list[dict[str, Any]] = []
        self.server: TestServer | None = None

    async def _brief(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        await asyncio.sleep(self.delay)
        return web.Response(status=self.brief_status, body=self.brief_body)

    async def _report(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        await asyncio.sleep(self.delay)
        return web.Response(status=self.report_status)

    async def _transfer(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        self.transfer_arrived.set()
        if self.transfer_hold is not None:
            await self.transfer_hold.wait()
        await asyncio.sleep(self.delay)
        return web.Response(
            status=self.transfer_status,
            body=self.transfer_body,
            content_type="application/json",
        )

    async def _ready(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        await asyncio.sleep(self.delay)
        if not self.ready_body:
            return web.Response(status=self.ready_status)
        return web.Response(
            status=self.ready_status, body=self.ready_body, content_type="application/json"
        )

    async def _recording_stop(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        await asyncio.sleep(self.delay)
        return web.Response(
            status=self.recording_stop_status,
            body=self.recording_stop_body,
            content_type="application/json",
        )

    async def _originate(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        await asyncio.sleep(self.delay)
        headers = (
            {"Retry-After": self.originate_retry_after}
            if self.originate_retry_after is not None
            else None
        )
        return web.Response(
            status=self.originate_status,
            body=self.originate_body,
            content_type="application/json",
            headers=headers,
        )

    async def _destinations(self, request: web.Request) -> web.StreamResponse:
        await self._record(request)
        await asyncio.sleep(self.delay)
        return web.Response(
            status=self.destinations_status,
            body=self.destinations_body,
            content_type="application/json",
        )

    async def _record(self, request: web.Request) -> None:
        self.requests.append(
            {
                "method": request.method,
                "path": request.path,
                "headers": dict(request.headers),
                "body": await request.read(),
            }
        )

    def app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/voice/sessions/{token}", self._brief)
        app.router.add_post("/voice/sessions/{token}/report", self._report)
        app.router.add_post("/voice/sessions/{token}/transfer", self._transfer)
        app.router.add_post("/voice/sessions/{token}/ready", self._ready)
        app.router.add_post("/voice/sessions/{token}/recording/stop", self._recording_stop)
        app.router.add_post("/voice/sessions/{token}/originate", self._originate)
        app.router.add_get("/voice/sessions/{token}/destinations", self._destinations)
        return app

    @property
    def url(self) -> str:
        assert self.server is not None
        return str(self.server.make_url("")).rstrip("/")
