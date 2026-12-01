"""
MuleShield - request hardening as plain ASGI middleware (works with FastAPI and Starlette).

    RequestContext   request id, response time header, security headers, request metrics     (always on)
    RateLimiter      per-client limit on write requests                                      (env MULESHIELD_RATE_LIMIT, per minute; 0 = off)
    ApiKeyGuard      write requests need the header  x-api-key                              (env MULESHIELD_API_KEY; empty = off)

Reads (GET) are never rate limited or key-protected, so the dashboard and health checks keep working.
"""
import json
import time
import uuid
from collections import defaultdict, deque

WRITE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}

METRICS = {"started": time.time(), "requests": defaultdict(int), "latency_ms_sum": 0.0, "latency_count": 0}


def _header(scope, name):
    name = name.lower().encode()
    for k, v in scope.get("headers", []):
        if k == name:
            return v.decode("latin-1")
    return None


async def _reply(send, status, payload, extra=None):
    body = json.dumps(payload).encode()
    headers = [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())] + (extra or [])
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


class RequestContext:
    SECURITY = [(b"x-content-type-options", b"nosniff"), (b"x-frame-options", b"SAMEORIGIN"),
                (b"referrer-policy", b"no-referrer")]

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        rid = _header(scope, "x-request-id") or uuid.uuid4().hex[:12]
        t0 = time.perf_counter()
        status = {"code": 500}

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                status["code"] = message["status"]
                ms = (time.perf_counter() - t0) * 1000
                message = dict(message)
                message["headers"] = list(message.get("headers", [])) + self.SECURITY + [
                    (b"x-request-id", rid.encode()), (b"x-response-time-ms", f"{ms:.2f}".encode())]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            METRICS["requests"][(scope["method"], f"{status['code'] // 100}xx")] += 1
            METRICS["latency_ms_sum"] += (time.perf_counter() - t0) * 1000
            METRICS["latency_count"] += 1


class RateLimiter:
    """Sliding one-minute window per client address, writes only."""

    def __init__(self, app, per_minute=0, clock=time.monotonic):
        self.app, self.limit, self.clock = app, int(per_minute or 0), clock
        self.hits = defaultdict(deque)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not self.limit or scope["method"] not in WRITE_METHODS:
            return await self.app(scope, receive, send)
        client = (scope.get("client") or ("unknown", 0))[0]
        now, q = self.clock(), self.hits[client]
        while q and now - q[0] > 60:
            q.popleft()
        if len(q) >= self.limit:
            retry = max(1, int(60 - (now - q[0])))
            return await _reply(send, 429, {"detail": f"Too many write requests. Try again in {retry} seconds."},
                                [(b"retry-after", str(retry).encode())])
        q.append(now)
        await self.app(scope, receive, send)


class ApiKeyGuard:
    def __init__(self, app, api_key=""):
        self.app, self.key = app, api_key or ""

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not self.key or scope["method"] not in WRITE_METHODS:
            return await self.app(scope, receive, send)
        if _header(scope, "x-api-key") != self.key:
            return await _reply(send, 401, {"detail": "A valid x-api-key header is required for this request."})
        await self.app(scope, receive, send)


def prometheus_text(gauges):
    """Plain-text metrics in the Prometheus format. gauges = {name: [(labels dict, value), ...]}"""
    lines = ["# TYPE muleshield_http_requests_total counter"]
    for (method, cls), n in sorted(METRICS["requests"].items()):
        lines.append(f'muleshield_http_requests_total{{method="{method}",status="{cls}"}} {n}')
    cnt = METRICS["latency_count"]
    lines += ["# TYPE muleshield_http_request_ms_avg gauge",
              f"muleshield_http_request_ms_avg {METRICS['latency_ms_sum'] / cnt if cnt else 0:.3f}",
              "# TYPE muleshield_uptime_seconds gauge", f"muleshield_uptime_seconds {time.time() - METRICS['started']:.0f}"]
    for name, series in gauges.items():
        lines.append(f"# TYPE muleshield_{name} gauge")
        for labels, value in series:
            tag = "{" + ",".join(f'{k}="{v}"' for k, v in labels.items()) + "}" if labels else ""
            lines.append(f"muleshield_{name}{tag} {value}")
    return "\n".join(lines) + "\n"
