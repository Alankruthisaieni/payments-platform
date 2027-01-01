"""Layer 5: who is calling, and what may they do.

Demo API keys only. A real system would use a login service (OAuth/SSO), not keys in settings.
"""
import hmac
from dataclasses import dataclass

from fastapi import Header, HTTPException

from app.config import settings


@dataclass(frozen=True)
class User:
    name: str
    role: str  # client, operator or approver


def current_user(x_api_key: str = Header()) -> User:
    """API_KEYS looks like "key:name:role,key:name:role"."""
    
    for entry in filter(None, settings.api_keys.split(",")):
        key, name, role = entry.strip().split(":")
        if hmac.compare_digest(key.encode(), x_api_key.encode()):
            return User(name, role)
    raise HTTPException(401, "Unknown API key")


def require(user: User, *roles: str) -> None:
    if user.role not in roles:
        raise HTTPException(403, f"Role '{user.role}' may not do this. Needs: {', '.join(roles)}")
