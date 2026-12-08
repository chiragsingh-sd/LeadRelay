from fastapi import APIRouter, Header, HTTPException, Request, Response, status

from app.config import settings
from app.schemas.webhook import WebhookLeadOut
from app.services.webhook_ingestion import ingest_webhook_lead

router = APIRouter(prefix="/v1/webhooks", tags=["webhooks"])


@router.post("/{tenant_slug}/leads", response_model=WebhookLeadOut)
async def receive_tenant_lead_webhook(
    tenant_slug: str,
    request: Request,
    response: Response,
    x_leadrelay_signature: str | None = Header(default=None, alias="X-LeadRelay-Signature"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> WebhookLeadOut:
    """Ingest a signed tenant lead webhook and enqueue qualification post-commit."""
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared_length = int(content_length.strip())
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid Content-Length header",
            ) from exc
        if declared_length < 0:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid Content-Length header",
            )
        if declared_length > settings.WEBHOOK_MAX_BODY_BYTES:
            raise HTTPException(status_code=413, detail="Payload too large")

    raw_body = await request.body()
    result = await ingest_webhook_lead(
        tenant_slug=tenant_slug,
        raw_body=raw_body,
        signature=x_leadrelay_signature,
        x_idempotency_key=x_idempotency_key,
        x_correlation_id=x_correlation_id,
    )
    response.status_code = (
        status.HTTP_200_OK if result.duplicate else status.HTTP_202_ACCEPTED
    )
    response.headers["X-Correlation-ID"] = result.correlation_id
    return result
