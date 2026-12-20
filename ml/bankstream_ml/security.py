"""Local bearer authentication and separate reviewer authorization."""
import hmac
import os

from fastapi import HTTPException, Request


def matches_secret(provided: str, expected: str) -> bool:
    return bool(expected and provided and hmac.compare_digest(provided.encode(), expected.encode()))


def authorize_request(request: Request):
    token = os.getenv("BANKSTREAM_API_TOKEN", "")
    path = request.url.path
    public = path in {"/", "/health", "/metrics", "/docs", "/openapi.json", "/redoc"} or path.startswith("/assets/")
    if token and not public:
        authorization = request.headers.get("Authorization", "")
        provided = authorization.removeprefix("Bearer ") if authorization.startswith("Bearer ") else ""
        if not matches_secret(provided, token):
            raise HTTPException(status_code=401, detail="A valid bearer token is required",
                                headers={"WWW-Authenticate": "Bearer"})


def authorize_reviewer(request: Request):
    token = os.getenv("BANKSTREAM_REVIEW_TOKEN", "")
    if not token:
        raise HTTPException(status_code=503, detail="Reviewer access is not configured")
    if not matches_secret(request.headers.get("X-Review-Token", ""), token):
        raise HTTPException(status_code=403, detail="Reviewer token required")
