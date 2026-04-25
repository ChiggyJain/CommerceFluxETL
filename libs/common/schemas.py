
from decimal import Decimal
from datetime import datetime
from typing import Literal, Optional
from pydantic import BaseModel, ConfigDict, Field



class CDCEvent(BaseModel):
    event_id: str = Field(min_length=1)
    source_table: str = Field(min_length=1)
    operation: str = Field(pattern="^(INSERT|UPDATE|DELETE)$")
    event_ts: datetime
    payload: dict


"""
Pydantic model that represents CDC (Change Data Capture) metadata
{
  "__op": "u",
  "__table": "students",
  "__source_ts_ms": 1714000000000,
  "__deleted": null
}
After parsing:
Alias bridges that gap
print(cdc.op)
"""

class CDCMeta(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    op: Literal["c", "u", "d", "r"] = Field(alias="__op")
    table: str = Field(alias="__table")
    source_ts_ms: int = Field(alias="__source_ts_ms")
    deleted: Optional[str] = Field(default=None, alias="__deleted")


# inheritance concept
class OrderEvent(CDCMeta):
    id: int
    customer_id: int
    order_status: str
    order_amount: Decimal
    created_at: str
    updated_at: str

# inheritance concept
class PaymentEvent(CDCMeta):
    id: int
    order_id: int
    payment_status: str
    payment_method: str
    paid_amount: Decimal
    created_at: str
    updated_at: str


class CuratedOrderEvent(BaseModel):
    id: int
    customer_id: int
    order_status: str
    order_amount: Decimal
    created_at: str
    updated_at: str
    op: str
    table: str
    source_ts_ms: int
    transformed_at: datetime
    source_topic: str
    source_partition: int
    source_offset: int


class CuratedPaymentEvent(BaseModel):
    id: int
    order_id: int
    payment_status: str
    payment_method: str
    paid_amount: Decimal
    created_at: str
    updated_at: str
    op: str
    table: str
    source_ts_ms: int
    transformed_at: datetime
    source_topic: str
    source_partition: int
    source_offset: int

    
    