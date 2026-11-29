"""
Every route's access rule, read from the app itself.

ACCESS lists each route and who may call it. A route added without an entry fails
`test_every_route_has_a_declared_access_rule`, so each new route needs a deliberate decision.
The request tests then check that the rule really holds: no credentials → 401, a role too low → 403.
"""

from unittest.mock import patch

import httpx
import pytest
from fastapi.routing import APIRoute, APIWebSocketRoute
from starlette.routing import Mount, Route

from pytaskq.core import auth
from pytaskq.core.config import settings
from pytaskq.core.dependencies import current_user
from pytaskq.main import app

PASSWORD = "correct horse battery"

# "public": anyone; "signed_in": any user (checks the caller itself); "self": the route checks the caller
# in its own code (the WebSocket); otherwise the lowest role allowed.
ACCESS = {
    ("GET", "/"): "public",
    ("GET", "/health"): "public",
    ("GET", "/openapi.json"): "public",
    ("GET", "/docs"): "public",
    ("GET", "/docs/oauth2-redirect"): "public",
    ("GET", "/redoc"): "public",
    ("GET", "/auth/status"): "public",
    ("POST", "/auth/setup"): "public",
    ("POST", "/auth/login"): "public",
    ("POST", "/auth/logout"): "public",
    ("GET", "/auth/invites/{token}"): "public",
    ("POST", "/auth/invites/{token}/accept"): "public",
    ("WS", "/ws/dashboard"): "self",

    ("GET", "/auth/me"): "signed_in",
    ("POST", "/auth/me/password"): "signed_in",
    ("GET", "/auth/me/tokens"): "signed_in",
    ("POST", "/auth/me/tokens"): "signed_in",
    ("PATCH", "/auth/me/tokens/{token_id}"): "signed_in",
    ("DELETE", "/auth/me/tokens/{token_id}"): "signed_in",

    ("GET", "/task/{task_id}"): "viewer",
    ("GET", "/tasks"): "viewer",
    ("GET", "/tasks/history"): "viewer",
    ("GET", "/tasks/registered"): "viewer",
    ("GET", "/dlq"): "viewer",
    ("GET", "/metrics"): "viewer",
    ("GET", "/metrics/prometheus"): "viewer",
    ("GET", "/system/stats"): "viewer",
    ("GET", "/system/workers"): "viewer",
    ("GET", "/system/performance"): "viewer",
    ("GET", "/queues"): "viewer",
    ("GET", "/workflows"): "viewer",
    ("GET", "/workflows/{workflow_id}"): "viewer",

    ("POST", "/task/enqueue"): "operator",
    ("POST", "/task/schedule"): "operator",
    ("POST", "/task/{task_id}/cancel"): "operator",
    ("POST", "/dlq/replay/{task_id}"): "operator",
    ("POST", "/dlq/purge/{task_id}"): "operator",
    ("POST", "/dlq/purge_all"): "operator",
    ("POST", "/dlq/retry_all"): "operator",
    ("POST", "/queues/{name}/pause"): "operator",
    ("POST", "/queues/{name}/resume"): "operator",
    ("POST", "/workflows"): "operator",
    ("POST", "/workflows/{workflow_id}/cancel"): "operator",
    ("POST", "/workflows/{workflow_id}/retry"): "operator",

    ("GET", "/auth/users"): "admin",
    ("PATCH", "/auth/users/{username}"): "admin",
    ("DELETE", "/auth/users/{username}"): "admin",
    ("GET", "/auth/invites"): "admin",
    ("POST", "/auth/invites"): "admin",
    ("DELETE", "/auth/invites/{invite_id}"): "admin",
}


def _calls(dependant):
    for d in dependant.dependencies:
        yield d.call
        yield from _calls(d)


def _required(route) -> str:
    """The access rule the app really enforces on a route, from its dependency tree."""
    roles, signed_in = [], False
    for call in _calls(route.dependant):
        if call is current_user:
            signed_in = True
        elif getattr(call, "__qualname__", "") == "require.<locals>.checker":
            cells = dict(zip(call.__code__.co_freevars, call.__closure__ or ()))
            roles.append(cells["role"].cell_contents)
    if roles:
        return max(roles, key=auth.ROLE_LEVEL.__getitem__)
    return "signed_in" if signed_in else "public"


def _routes(routes):
    """Every route, also inside included routers (newer FastAPI keeps those as one nested entry)."""
    for route in routes:
        inner = getattr(route, "original_router", None)
        if inner is not None:
            yield from _routes(inner.routes)
        else:
            yield route


def _actual() -> dict:
    out = {}
    for route in _routes(app.routes):
        if isinstance(route, Mount):                    # the built dashboard's files, present only when built
            continue
        if isinstance(route, APIWebSocketRoute):
            out[("WS", route.path)] = "self" if ACCESS.get(("WS", route.path)) == "self" else "public"
        elif isinstance(route, APIRoute):
            for method in route.methods:
                out[(method, route.path)] = _required(route)
        elif isinstance(route, Route):
            for method in route.methods or ():
                if method != "HEAD":
                    out[(method, route.path)] = "public"
    return out


def test_every_route_has_a_declared_access_rule():
    actual = _actual()
    assert set(actual) - set(ACCESS) == set(), "new route(s): add each to ACCESS with who may call it"
    assert set(ACCESS) - set(actual) == set(), "ACCESS lists route(s) that no longer exist"


def test_every_route_enforces_its_declared_access_rule():
    actual = _actual()
    wrong = {k: (ACCESS[k], v) for k, v in actual.items() if ACCESS.get(k) != v}
    assert wrong == {}, "route: (declared, enforced)"


def test_every_write_needs_at_least_an_operator_unless_it_is_about_the_caller():
    for (method, path), rule in ACCESS.items():
        if method in ("POST", "PATCH", "DELETE") and rule not in ("operator", "admin"):
            assert path.startswith("/auth/"), f"{method} {path} changes data but needs only {rule!r}"


# ── the rules hold on real requests ───────────────────────────────────────────

def _url(path: str) -> str:
    return path.replace("{", "").replace("}", "")       # /task/{task_id} → /task/task_id


GUARDED = sorted(k for k, v in ACCESS.items() if v in ("signed_in", "viewer", "operator", "admin"))
LOWER = {"operator": "viewer", "admin": "operator"}


@pytest.fixture
async def env(r):
    with patch("pytaskq.core.redis_client.r", r), patch.object(settings, "PYTASKQ_AUTH", "on"), \
         patch.object(settings, "MASTER_KEY", ""):
        clients = []

        async def client(role=None, **headers):
            c = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test", headers=headers)
            clients.append(c)
            if role:
                await auth.create_user(r, f"user-{role}", PASSWORD, role)
                res = await c.post("/auth/login", json={"username": f"user-{role}", "password": PASSWORD})
                assert res.status_code == 200, res.text
            return c

        yield r, client
        for c in clients:
            await c.aclose()


@pytest.mark.parametrize("method,path", GUARDED)
async def test_a_guarded_route_refuses_a_caller_without_credentials(env, method, path):
    r, client = env
    c = await client()
    res = await c.request(method, _url(path), json={})
    assert res.status_code == 401, f"{method} {path}: {res.status_code} {res.text[:200]}"
    assert await r.dbsize() == 0, "a refused request wrote to Redis"


@pytest.mark.parametrize("method,path", GUARDED)
async def test_a_guarded_route_refuses_a_revoked_or_made_up_token(env, method, path):
    _, client = env
    c = await client(Authorization="Bearer ptq_not_a_real_token")
    assert (await c.request(method, _url(path), json={})).status_code == 401


@pytest.mark.parametrize("method,path", sorted(k for k in GUARDED if ACCESS[k] in LOWER))
async def test_a_guarded_route_refuses_a_role_one_level_too_low(env, method, path):
    r, client = env
    c = await client(role=LOWER[ACCESS[(method, path)]])
    before = sorted(await r.keys("*"))
    res = await c.request(method, _url(path), json={})
    assert res.status_code == 403, f"{method} {path}: {res.status_code} {res.text[:200]}"
    assert sorted(await r.keys("*")) == before, "a refused request wrote to Redis"


@pytest.mark.parametrize("method,path", sorted(k for k in GUARDED if ACCESS[k] == "viewer"))
async def test_a_viewer_can_read_every_viewer_route(env, method, path):
    _, client = env
    c = await client(role="viewer")
    assert (await c.request(method, _url(path))).status_code not in (401, 403)
