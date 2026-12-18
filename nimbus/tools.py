"""Контракты HTTP-инструментов и клиент внутреннего сервиса NimbusDesk."""

import os
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError


class Args(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Account(Args):
    tenant_id: str
    name: str
    plan: str
    region: str
    storage_used_gib: int
    storage_limit_gib: int


class Service(Args):
    service_id: Literal["auth", "upload", "search"]


class ServiceStatus(Service):
    region: str
    status: Literal["operational", "degraded", "outage"]
    incident_id: str | None
    description: str


class TicketId(Args):
    ticket_id: str = Field(pattern=r"^T[0-9]+$")


class Draft(Service):
    subject: str = Field(pattern=r"\S")
    description: str = Field(pattern=r"\S")
    priority: Literal["P1", "P2", "P3"]


class CreateTicket(Draft):
    proposal_id: str = Field(pattern=r"\S")


class Ticket(Draft, TicketId):
    tenant_id: str
    user_id: str
    status: str


SCHEMAS = {
    "get_account": (Args, Account),
    "get_service_status": (Service, ServiceStatus),
    "get_ticket": (TicketId, Ticket),
    "create_ticket": (CreateTicket, Ticket),
}


class ToolError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


async def call(name: str, args: dict, *, token: str, space: str, timeout: float,
               lose_response: bool = False) -> dict:
    if not isinstance(name, str) or name not in SCHEMAS:
        raise ToolError("unknown_tool")

    request, result = SCHEMAS[name]
    try:
        payload = request.model_validate(args).model_dump()
    except ValidationError:
        raise ToolError("invalid") from None

    headers = {
        "Authorization": f"Bearer {token}",
        "X-Domain-Secret": os.environ["DOMAIN_SECRET"],
        "X-Space": space,
        "X-Lose-Response": str(lose_response),
    }
    async with httpx.AsyncClient(base_url=os.environ["DOMAIN_URL"], timeout=timeout,
                                 trust_env=False) as client:
        response = await client.post(f"/tools/{name}", json=payload, headers=headers)

    if response.status_code in (401, 403, 404):
        raise ToolError("denied")
    if response.status_code == 409:
        raise ToolError("conflict")
    if response.is_client_error and response.status_code != 429:
        raise ToolError("invalid")
    response.raise_for_status()

    try:
        return result.model_validate_json(response.content).model_dump()
    except ValidationError:
        raise ToolError("invalid_response") from None
