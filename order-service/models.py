import uuid
from pydantic import BaseModel


class OrderRequest(BaseModel):
    customer_name: str
    restaurant_name: str
    items: list[str]
    total_amount: float


class OrderEvent(BaseModel):
    order_id: str
    customer_name: str
    restaurant_name: str
    items: list[str]
    total_amount: float
    status: str = "CREATED"

    @classmethod
    def from_request(cls, request: OrderRequest) -> "OrderEvent":
        return cls(
            order_id=str(uuid.uuid4()),
            customer_name=request.customer_name,
            restaurant_name=request.restaurant_name,
            items=request.items,
            total_amount=request.total_amount,
        )
