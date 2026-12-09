from datetime import datetime
from typing import Optional
from fastapi import APIRouter
from pydantic import BaseModel
from linkcheck.on_demand_url_checker import AsyncURLChecker, diagnose_link_status

# On-demand single URL check. Stateless: no database required.
router = APIRouter(tags=["check"])

# Request/response models for on-demand checking
class LinkCheckRequest(BaseModel):
    url: str
    check_ogc_capabilities: Optional[bool] = False

class LinkCheckResponse(BaseModel):
    url: str
    status_code: Optional[int] = None
    valid: bool
    content_type: Optional[str] = None
    content_size: Optional[int] = None
    error: Optional[str] = None
    is_redirect: Optional[bool] = None
    final_url: Optional[str] = None
    gis_capabilities: Optional[dict] = None
    diagnosis: str
    timestamp: datetime

# Endpoint to check a single URL on-demand
@router.post('/check-url', response_model=LinkCheckResponse)
async def check_single_url(request: LinkCheckRequest):
    """
    Check a single URL on-demand without storing results in database.
    """
    # Perform URL check
    async with AsyncURLChecker() as checker:
        result = await checker.check_url(request.url, request.check_ogc_capabilities)

    gis_cap = result.get('gis_capabilities')
    print(f"GIS Capabilities: {gis_cap}")

    return LinkCheckResponse(
        url=request.url,
        status_code=result.get('status_code'),
        valid=result['valid'],
        content_type=result.get('content_type'),
        content_size=result.get('content_size'),
        error=result.get('error'),
        is_redirect=result.get('is_redirect'),
        final_url=result.get('final_url'),
        gis_capabilities=result.get('gis_capabilities'),
        diagnosis=diagnose_link_status(result),
        timestamp=datetime.now()
    )
