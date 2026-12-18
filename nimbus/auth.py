"""Вход в веб-чат. В cookie попадает только случайный ключ сеанса."""

from secrets import token_urlsafe
from time import monotonic
from typing import Annotated, NamedTuple

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response

from .common import bearer, identity

router = APIRouter()
COOKIE = "nimbus_session"
LIFETIME = 24 * 60 * 60


class Session(NamedTuple):
    user_id: str
    authorization: str
    expires: float


# У приложения один процесс. При его перезапуске пользователи входят заново.
sessions: dict[str, Session] = {}


@router.post("/login")
async def login(request: Request, response: Response, authorization: str = Header(""),
                x_nimbus_user: str = Header("")):
    user_id = identity(bearer(authorization))["user_id"]
    if user_id != x_nimbus_user:
        raise HTTPException(401, "invalid_credentials")

    now = monotonic()
    previous = request.cookies.get(COOKIE)
    for key, session in list(sessions.items()):
        if key == previous or session.expires <= now:
            del sessions[key]

    key = token_urlsafe(32)
    sessions[key] = Session(user_id, authorization, now + LIFETIME)
    response.set_cookie(COOKIE, key, max_age=LIFETIME, httponly=True, samesite="strict",
                        secure=request.url.scheme == "https")
    return {"user_id": user_id}


def browser_session(request: Request) -> Session:
    session = sessions.get(request.cookies.get(COOKIE, ""))
    if not session or session.expires <= monotonic():
        raise HTTPException(401, "invalid_session")

    # Cookie общая для вкладок. После смены аккаунта старая вкладка не должна
    # отправить сообщение или изменить память другого пользователя.
    name = request.headers.get("X-Nimbus-User")
    if (request.method != "GET" or name is not None) and name != session.user_id:
        raise HTTPException(401, "user_changed")
    return session


@router.post("/logout")
async def logout(request: Request, response: Response):
    browser_session(request)
    del sessions[request.cookies[COOKIE]]
    response.delete_cookie(COOKIE, httponly=True, samesite="strict")


async def credentials(request: Request, authorization: str | None = Header(None)) -> str:
    if authorization is not None:
        return authorization
    return browser_session(request).authorization


Authorization = Annotated[str, Depends(credentials)]
