from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

Account = Field(min_length=1, max_length=64)


class PaymentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(min_length=1, max_length=64)
    payer_account: str = Account
    payee_account: str = Account
    amount_minor: int = Field(gt=0, le=10**12, strict=True)
    currency: str = Field(pattern="^[A-Z]{3}$")

    @model_validator(mode="after")
    def different_accounts(self):
        if self.payer_account == self.payee_account:
            raise ValueError("payer and payee must differ")
        return self


class ReplayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    payment_id: UUID
    reason: str = Field(min_length=5, max_length=500)


class PaymentResponse(PaymentRequest):
    id: UUID
    status: str
