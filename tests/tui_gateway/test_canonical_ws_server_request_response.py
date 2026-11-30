"""Responses to sidecar server requests (e.g. display.install.sudo) on the canonical WebSocket.

When ``_dispatch_request`` routes through ``AuthorityConnection``, responses to
``tui_gateway.server_requests`` (including unpinned ``server._ask`` prompts) must still
settle the pending sidecar request instead of falling through to
``AuthorityConnection.dispatch`` and being dropped as unknown.
"""
from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace

import pytest

from gateway.runtime_bootstrap import _PURPOSE_CAPABILITIES
from gateway.session_authority import SessionAuthority
from gateway.session_controls import AuthorityConnection
from tests.gateway.fixtures.storage_handles import storage_handle
from tests.waiting import async_wait_until
from tui_gateway import server, server_requests
from tui_gateway.ws import WSTransport, _dispatch_request


class _Peer(WSTransport):
    def __init__(self, loop: asyncio.AbstractEventLoop, identity: dict) -> None:
        super().__init__(object(), loop, auth_identity=identity)
        self.frames: list[dict] = []

    def write(self, obj: dict) -> bool:
        self.frames.append(obj)
        return True


@pytest.fixture()
def canonical_ws(tmp_path, monkeypatch):
    frames: list[dict] = []
    monkeypatch.setattr(server_requests, "_write", frames.append)
    monkeypatch.setattr(server_requests, "_emit", lambda event, sid, payload: None)
    monkeypatch.setattr(server_requests, "_answerable", lambda sid: True)
    server_requests.reset_for_tests()

    home = str(server._launch_home())
    store = storage_handle(tmp_path)
    authority = SessionAuthority(
        SimpleNamespace(),
        profile_id=home,
        instance_id="test-ws",
        persistence=store,
        epoch=store.runtime.begin_epoch(instance_id="test-ws"),
    )
    identity = {
        "user_id": "human",
        "profile_id": home,
        "capabilities": _PURPOSE_CAPABILITIES["interactive"],
    }
    yield authority, identity, frames
    server_requests.reset_for_tests()


async def _ask_and_reply(
    authority: SessionAuthority,
    identity: dict,
    frames: list[dict],
    reply_builder,
) -> str:
    loop = asyncio.get_running_loop()
    transport = _Peer(loop, identity)
    conn = AuthorityConnection(authority, transport, identity)
    asked: list[str] = []
    worker = threading.Thread(
        target=lambda: asked.append(
            server._ask("display.install.sudo", "", {"profile_key": "default"}, timeout=5)
        ),
        daemon=True,
    )
    worker.start()
    try:
        request = await async_wait_until(lambda: frames[0] if frames else None, timeout=5)
        assert request["method"] == "display.install.sudo"
        assert request["id"].startswith("srq-")

        resp = await _dispatch_request(conn, reply_builder(request["id"]), None, transport)
        assert resp is None
        await asyncio.to_thread(worker.join, 5)
        assert not worker.is_alive()
        assert server_requests.open_request_count() == 0
        return asked[0]
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_canonical_ws_settles_server_ask_with_value(canonical_ws):
    authority, identity, frames = canonical_ws
    answer = await _ask_and_reply(
        authority,
        identity,
        frames,
        lambda rid: {"jsonrpc": "2.0", "id": rid, "result": {"value": "s3cr3t"}},
    )
    assert answer == "s3cr3t"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply_builder",
    [
        lambda rid: {"jsonrpc": "2.0", "id": rid, "error": {"code": -32000, "message": "cancelled"}},
        lambda rid: {"jsonrpc": "2.0", "id": rid, "result": {"value": ""}},
    ],
)
async def test_canonical_ws_settles_server_ask_on_skip_or_cancel(canonical_ws, reply_builder):
    authority, identity, frames = canonical_ws
    answer = await _ask_and_reply(authority, identity, frames, reply_builder)
    assert answer == ""
