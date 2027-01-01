"""Nexus: attended, browser-based remote assistance. No remote OS agent."""
import asyncio
import hashlib
import json
import os
import secrets
import time
from contextlib import asynccontextmanager
from html import escape
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

ROOT = Path(__file__).parent
INVITE_TTL = 900
SESSION_TTL = 3600
AUTH_TTL = 8 * 3600
COOKIE = "nexus_local_operator_8788"
MAX_SIGNAL = 65536

def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()

def now():
    return time.monotonic()

class Login(BaseModel):
    password: str = Field(max_length=256)

class Nexus:
    def __init__(self, password, public_origin=None, ice_servers=None, local_only=False):
        if local_only and public_origin:
            raise RuntimeError("Password-free mode cannot be used with a public origin.")
        self.local_only = local_only
        if not local_only and (not isinstance(password, str) or len(password) < 12 or password == "change-me-in-production"):
            raise RuntimeError("Set NEXUS_OPERATOR_PASS to a strong password of at least 12 characters.")
        self.password = password
        self.origin = public_origin.rstrip("/") if public_origin else None
        if self.origin:
            parsed = urlsplit(self.origin)
            if parsed.scheme != "https" or not parsed.netloc or parsed.path or parsed.query or parsed.fragment or parsed.username:
                raise RuntimeError("NEXUS_PUBLIC_ORIGIN must be an HTTPS origin, with no path.")
        self.ice = ice_servers if ice_servers is not None else [{"urls": "stun:stun.l.google.com:19302"}]
        self.operators = {}
        self.sessions = {}
        self.attempts = {}
        self.lock = asyncio.Lock()

    def allowed_origin(self, headers, scheme="http"):
        expected = self.origin
        if not expected:
            host = headers.get("host", "")
            # Local development only; never infer a public deployment origin from Host.
            parsed = urlsplit("//" + host)
            if parsed.hostname not in {"localhost", "127.0.0.1", "::1"}:
                return False
            expected = "http://" + host
        return headers.get("origin") == expected

    def operator(self, cookies):
        key = cookies.get(COOKIE)
        if not key:
            return None
        key = digest(key)
        return key if self.operators.get(key, 0) > now() else None

    async def stop(self, sid, why):
        async with self.lock:
            session = self.sessions.pop(sid, None)
            peers = list(session["peers"].values()) if session else []
        for peer in peers:
            try:
                await peer.send_json({"type": "ended", "reason": why})
                await peer.close(code=1000)
            except Exception:
                pass

    async def reap(self):
        while True:
            await asyncio.sleep(2)
            t = now()
            async with self.lock:
                expired = [sid for sid,s in self.sessions.items() if s["expires"] <= t or
                           (not s["claimed"] and s["invite_expires"] <= t) or
                           self.operators.get(s["owner"], 0) <= t]
                self.operators = {k:v for k,v in self.operators.items() if v > t}
                self.attempts = {k:v for k,v in self.attempts.items() if v[0] > t-60}
            for sid in expired:
                await self.stop(sid, "Session expired")

    async def send(self, ws, obj):
        try:
            await ws.send_json(obj)
        except Exception:
            pass

    async def ws_handler(self, ws: WebSocket):
        if not self.allowed_origin(ws.headers):
            await ws.close(code=1008)
            return
        await ws.accept()
        sid = role = None
        joined = False
        try:
            raw = await asyncio.wait_for(ws.receive_text(), 10)
            if len(raw.encode()) > 4096:
                await ws.close(code=1008)
                return
            hello = json.loads(raw)
            if not isinstance(hello, dict) or hello.get("type") != "join":
                await ws.close(code=1008)
                return
            sid, role = hello.get("session"), hello.get("role")
            if not isinstance(sid, str) or role not in ("operator","guest"):
                await ws.close(code=1008)
                return
            async with self.lock:
                s = self.sessions.get(sid)
                valid = bool(s and s["expires"] > now() and role not in s["peers"])
                if valid and role == "operator":
                    valid = self.operator(ws.cookies) == s["owner"]
                if valid and role == "guest":
                    token = hello.get("token")
                    valid = (not s["claimed"] and s["invite_expires"] > now() and
                             isinstance(token, str) and secrets.compare_digest(digest(token), s["invite"]))
                if valid:
                    if role == "guest":
                        s["claimed"] = True
                        s["invite"] = None
                    s["peers"][role] = ws
                    joined = True
                    other = s["peers"].get("guest" if role == "operator" else "operator")
                else:
                    other = None
            if not joined:
                await ws.send_json({"type":"error","message":"Invitation invalid, expired, already used, or unauthorized."})
                await ws.close(code=1008)
                return
            await ws.send_json({"type":"joined","iceServers":self.ice,"ready":bool(other)})
            if other:
                await self.send(other, {"type":"ready"})
            count, window = 0, now()
            while True:
                raw = await ws.receive_text()
                if len(raw.encode()) > MAX_SIGNAL:
                    await ws.close(code=1009)
                    return
                t = now()
                if t-window >= 1:
                    count, window = 0,t
                count += 1
                if count > 100:
                    await ws.close(code=1008)
                    return
                msg = json.loads(raw)
                if not isinstance(msg, dict):
                    continue
                kind = msg.get("type")
                if kind == "leave":
                    return
                if kind not in ("offer","answer","ice"):
                    continue
                if kind in ("offer","answer"):
                    if (kind == "offer" and role != "guest") or (kind == "answer" and role != "operator"):
                        continue
                    data = msg.get("description")
                    if not isinstance(data,dict) or data.get("type") != kind or not isinstance(data.get("sdp"),str):
                        continue
                    packet = {"type":kind,"description":{"type":kind,"sdp":data["sdp"]}}
                else:
                    candidate = msg.get("candidate")
                    if not isinstance(candidate,dict) or not isinstance(candidate.get("candidate"),str):
                        continue
                    packet = {"type":"ice","candidate":{k:candidate[k] for k in
                              ("candidate","sdpMid","sdpMLineIndex","usernameFragment") if k in candidate}}
                async with self.lock:
                    s = self.sessions.get(sid)
                    target = s["peers"].get("guest" if role == "operator" else "operator") if s else None
                if target:
                    await self.send(target,packet)
        except (WebSocketDisconnect, asyncio.TimeoutError, ValueError, RuntimeError):
            pass
        finally:
            if joined:
                # Either participant leaving ends the session, including the single-use invite.
                await self.stop(sid, "A participant disconnected")
            try:
                await ws.close()
            except Exception:
                pass

def create_app(password=None, public_origin=None, ice_servers=None, local_only=False):
    if password is None:
        password = os.environ.get("NEXUS_OPERATOR_PASS","")
    if public_origin is None:
        public_origin = os.environ.get("NEXUS_PUBLIC_ORIGIN")
    if ice_servers is None and os.environ.get("NEXUS_ICE_SERVERS"):
        ice_servers = json.loads(os.environ["NEXUS_ICE_SERVERS"])
    state = Nexus(password, public_origin, ice_servers, local_only)
    @asynccontextmanager
    async def lifespan(app):
        task = asyncio.create_task(state.reap())
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
            for sid in list(state.sessions):
                await state.stop(sid,"Server shutting down")
    app = FastAPI(title="Nexus", version="1.0", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.nexus = state

    @app.middleware("http")
    async def headers(request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Cross-Origin-Opener-Policy"] = "same-origin"
        response.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=(), display-capture=(self)"
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' blob:; media-src 'self' blob:; connect-src 'self' wss: ws:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
        return response

    def check_origin(request):
        if not state.allowed_origin(request.headers):
            raise HTTPException(403,"Origin not allowed")

    def require_operator(request):
        owner = state.operator(request.cookies)
        if owner is None:
            raise HTTPException(401,"Sign in required")
        return owner

    @app.get("/")
    async def home():
        return FileResponse(ROOT/"static"/"index.html")

    @app.get("/support")
    async def support():
        page = (ROOT / "static" / "support.html").read_text(encoding="utf-8")
        return HTMLResponse(page.replace("__NEXUS_PREVIEW_ORIGIN__", escape(state.origin or "")))

    @app.get("/healthz")
    async def health():
        return {"status":"ok"}

    @app.post("/api/local-login")
    async def local_login(request: Request):
        if not state.local_only:
            raise HTTPException(404, "Local access is disabled")
        check_origin(request)
        if not request.client or request.client.host not in {"127.0.0.1", "::1"}:
            raise HTTPException(403, "Local access only")
        if state.operator(request.cookies):
            return {"ok": True, "local": True}
        key = secrets.token_urlsafe(32)
        async with state.lock:
            state.operators[digest(key)] = now()+AUTH_TTL
        response = JSONResponse({"ok": True, "local": True})
        response.set_cookie(COOKIE,key,max_age=AUTH_TTL,httponly=True,samesite="strict",path="/")
        return response

    @app.post("/api/login")
    async def login(request:Request, payload:Login):
        if state.local_only:
            raise HTTPException(404, "Use local access")
        check_origin(request)
        ip = request.client.host if request.client else "unknown"
        async with state.lock:
            start, tries = state.attempts.get(ip,(now(),0))
            if now()-start >= 60:
                start,tries = now(),0
            if tries >= 5:
                raise HTTPException(429,"Too many attempts; wait one minute")
            state.attempts[ip] = (start,tries+1)
            if not secrets.compare_digest(payload.password.encode(), state.password.encode()):
                raise HTTPException(401,"Invalid password")
            previous = state.operator(request.cookies)
            key = secrets.token_urlsafe(32)
            state.operators[digest(key)] = now()+AUTH_TTL
            state.attempts.pop(ip,None)
        if previous:
            state.operators.pop(previous,None)
            for sid,s in list(state.sessions.items()):
                if s["owner"] == previous:
                    await state.stop(sid,"Operator signed in again")
        response = JSONResponse({"ok":True})
        response.set_cookie(COOKIE,key,max_age=AUTH_TTL,httponly=True,secure=bool(state.origin),samesite="strict",path="/")
        return response

    @app.get("/api/me")
    async def me(request:Request):
        require_operator(request)
        return {"ok":True, "local":state.local_only}

    @app.post("/api/logout")
    async def logout(request:Request):
        check_origin(request)
        owner = require_operator(request)
        state.operators.pop(owner,None)
        for sid,s in list(state.sessions.items()):
            if s["owner"] == owner:
                await state.stop(sid,"Operator signed out")
        response = JSONResponse({"ok":True})
        response.delete_cookie(COOKIE,path="/")
        return response

    @app.post("/api/sessions")
    async def create_session(request:Request):
        check_origin(request)
        owner = require_operator(request)
        async with state.lock:
            if any(s["owner"]==owner for s in state.sessions.values()):
                raise HTTPException(409,"End the previous session first")
            if len(state.sessions)>=100:
                raise HTTPException(503,"Session capacity reached")
            sid = secrets.token_urlsafe(16)
            token = secrets.token_urlsafe(32)
            state.sessions[sid] = {"owner":owner,"invite":digest(token),
                "invite_expires":now()+INVITE_TTL,"expires":now()+SESSION_TTL,
                "claimed":False,"peers":{}}
        return {"session":sid,"invite":token,"expires_in":INVITE_TTL}

    @app.delete("/api/sessions/{sid}")
    async def revoke(request:Request,sid:str):
        check_origin(request)
        owner = require_operator(request)
        s = state.sessions.get(sid)
        if not s or s["owner"] != owner:
            raise HTTPException(404,"Session not found")
        await state.stop(sid,"Operator ended the session")
        return {"ok":True}

    @app.websocket("/ws")
    async def ws(websocket:WebSocket):
        await state.ws_handler(websocket)

    app.mount("/static",StaticFiles(directory=ROOT/"static"),name="static")
    return app
