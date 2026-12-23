import secrets

from fastapi.security import HTTPBasic, HTTPBasicCredentials

from fastapi import Depends, Header, HTTPException, status

from app.core.config import get_settings


async def require_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> None:
    expected = get_settings().api_key
    if not expected:
        # Do not silently expose an unprotected API in a deployed environment.
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="API authentication is not configured",
        )
    if x_api_key is None or not secrets.compare_digest(x_api_key, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )


async def require_legacy_key(
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    login: HTTPBasicCredentials | None = Depends(HTTPBasic(auto_error=False)),
) -> None:
    if x_api_key is not None:
        await require_api_key(x_api_key)
        return
    try:
        await require_api_key(login.password if login and login.username == "api" else None)
    except HTTPException as error:
        if error.status_code == 401:
            error.headers = {"WWW-Authenticate": 'Basic realm="1C Analytics"'}
        raise
