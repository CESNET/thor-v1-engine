from pydantic import BaseModel, Field, TypeAdapter
from typing import Literal, Any, Annotated

class DomainEnlistMessage(BaseModel):
    id: str | None = None
    type: Literal["domain.enlist"]
    schema_version: int
    correlation_id: str
    domain: str
    occurred_at: str
    data: "DomainEnlistData"

class DomainEnlistData(BaseModel):
    origin: str
    args: dict[str, Any] = Field(default_factory=dict)


class ServiceDispatchMessage(BaseModel):
    id: str | None = None
    type: Literal["service.dispatch"]
    schema_version: int
    correlation_id: str
    domain: str
    occurred_at: str
    data: "ServiceDispatchData"


class ServiceDispatchData(BaseModel):
    node_id: str
    service: str
    flow_version: str
    args: dict[str, Any] = Field(default_factory=dict)
    facts: dict[str, Any] = Field(default_factory=dict)

Message = Annotated[
    DomainEnlistMessage|
    ServiceDispatchMessage,
    Field(discriminator="type"),
]

message_adapter = TypeAdapter(Message)