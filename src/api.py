from fastapi import FastAPI, HTTPException, Query
from dotenv import load_dotenv
from databases import Database
from typing import List, Optional
from pydantic import BaseModel
from datetime import datetime
import requests
import asyncpg
import logging
import os
from urllib.parse import quote
from typing import Dict, Any, Union
from linkcheck.ogc_services import process_ogc_links, detect_service_type, clean_bbox
from linkcheck.on_demand_url_checker import AsyncURLChecker, diagnose_link_status
from linkcheck.version import MODULE_VERSION
from fastapi.responses import JSONResponse
from concurrent.futures import ThreadPoolExecutor
from fastapi.exceptions import RequestValidationError

# Load environment variables from .env file
load_dotenv()


# Database connection setup
# user and password are percent-encoded so characters like '#', '?', '@' or ':' don't break URL parsing
DATABASE_URL = f"postgresql://{quote(os.environ.get('POSTGRES_USER', ''), safe='')}:{quote(os.environ.get('POSTGRES_PASSWORD', ''), safe='')}@{os.environ.get('POSTGRES_HOST')}:{os.environ.get('POSTGRES_PORT')}/{os.environ.get('POSTGRES_DB')}"

# if os.environ.get("POSTGRES_SCHEMA"):
#    unfortunately this does not work
#    DATABASE_URL += f"?options=-c+search_path%3D{quote_plus(os.environ.get('POSTGRES_SCHEMA'))}"

database = Database(DATABASE_URL)
schema = 'public'
if os.environ.get("POSTGRES_SCHEMA"):
    schema = os.environ.get("POSTGRES_SCHEMA")
print(f"DB: postgresql://{os.environ.get('POSTGRES_USER')}:*****@{os.environ.get('POSTGRES_HOST')}:{os.environ.get('POSTGRES_PORT')}/{os.environ.get('POSTGRES_DB')}; Schema: {schema}")

rootpath = os.environ.get("ROOTPATH") or "/"

# FastAPI app instance
app = FastAPI(
    title="Linkchecker-Liveness",
    summary="Evaluate the status of URLs from OGC data catalogues",
    root_path=rootpath
)

@app.exception_handler(RequestValidationError)
async def bad_request(request, exc):
    return JSONResponse(status_code=400, content={"error": str(exc.errors())})

logger = logging.getLogger(__name__)

# Define models for orchestrator usage
class ExtractLink(BaseModel):
    url: str
    format: Optional[str] = None # OGC service type (WMS, WFS, WMTS, WCS, OGC API)
    name: Optional[str] = None
    
class ExtractRecord(BaseModel):
    record_id: str
    links: List[ExtractLink]
    
class ExtractRequest(BaseModel):
    records: List[ExtractRecord]
    
# Define response models
class LinkResponse(BaseModel):
    id_link: int
    urlname: str
    deprecated: Optional[bool] = None
    consecutive_failures: Optional[int] = None
    link_type: Optional[str] = None
    link_size: Optional[int] = None
    last_modified: Optional[datetime] = None
    gis_capabilities: Optional[Union[Dict[str, Any], str]] = None
    caps_last_checked: Optional[datetime] = None  # last successful GetCapabilities fetch

class StatusResponse(LinkResponse):
    status_code: Optional[int] = None
    record_id: Optional[str] = None
    is_redirect: Optional[bool] = None
    error_message: Optional[str] = None
    timestamp: datetime

class TimeoutResponse(LinkResponse):
    status_code: Optional[int] = None  # Make status_code optional for timeout cases
    final_url: Optional[str] = None
    record_id: Optional[str] = None
    is_redirect: Optional[bool] = None
    error_message: Optional[str] = None
    timestamp: datetime

class SiteLinkCount(BaseModel):
    host: str
    total_links: int
    deprecated_links: int

    # New response models for on-demand checking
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

# Define status lists
REDIRECTION_STATUSES = [301, 302, 303, 304, 307, 308]
CLIENT_ERROR_STATUSES = [400, 401, 403, 404, 405, 409, 410]
SERVER_ERROR_STATUSES = [500, 501, 502, 503, 504]

# Helper function to execute SQL query and fetch results
async def fetch_data(query: str, values: dict = {}):
    try:
        return await database.fetch_all(query=query, values=values)
    except asyncpg.exceptions.UndefinedTableError:
        logging.error("The specified table does not exist", exc_info=True)
        raise HTTPException(status_code=500, detail="The specified table does not exist")
    except Exception as e:
        logging.error(f"Database query failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Database query failed")
    
@app.get('/health')
async def health_check():
    return {"status": "ok"}

@app.get('/version')
async def version():
    return {"module_version": MODULE_VERSION}

def process_links(record_id, link):
    try:
        ltype = detect_service_type(link.url, link.format)
        caps = process_ogc_links(link.url, ltype, link.name, record_id, raise_errors=True) if ltype else None
        bbox = clean_bbox(caps['bbox_wgs84']) if caps and caps.get('bbox_wgs84') else None
    except (requests.exceptions.MissingSchema,
        requests.exceptions.InvalidURL,
        requests.exceptions.InvalidSchema) as e:
        return {
            'url': link.url,
            'status': 'no_extent',
            'extents': [],
            'message': str(e),
        }
    except requests.exceptions.RequestException as e:
        code = getattr(e.response, 'status_code', None)
        status = 'no_extent' if code and code < 500 else 'unreachable'
        return {
            'url': link.url,
            'status': status,
            'extents': [],
            'message': str(e),
        }
    except Exception as e:
        return {
            'url': link.url,
            'status': 'no_extent',
            'extents': [],
            'message': str(e),
        }
    if bbox:
        return {
            'url': link.url,
            'status': 'extracted',
            'extents':[{'bbox': list(bbox)}],
        }
    return {
        'url': link.url,
        'status': 'no_extent',
        'extents': [],
        'message': 'No bbox found'
    }
        
@app.post('/v1/extract')
def extract_ogc_links(request: ExtractRequest):
    with ThreadPoolExecutor(max_workers=10) as pool:
        jobs = [(r.record_id, [pool.submit(process_links, r.record_id, l) for l in r.links])
            for r in request.records]
        results = [{'record_id': rid, 'links': [f.result() for f in fs]} for rid, fs in jobs]
    return {'module_version': MODULE_VERSION, 'results': results}

# Endpoint to check a single URL on-demand
@app.post('/check-url', response_model=LinkCheckResponse)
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

# Endpoint to retrieve data with redirection statuses
@app.get('/Redirection_URLs/3xx', response_model=List[StatusResponse])
async def get_redirection_statuses():
    query = f"""
        SELECT l.id_link, l.urlname, l.deprecated, l.consecutive_failures, l.link_type, l.link_size, l.last_modified, l.gis_capabilities, l.caps_last_checked,
               r.record_id, vh.status_code, vh.is_redirect, vh.error_message, vh.timestamp
        FROM {schema}.links l
        LEFT JOIN {schema}.records r ON l.fk_record = r.id
        JOIN {schema}.validation_history vh ON l.id_link = vh.fk_link
        WHERE vh.status_code = ANY(:statuses)
        AND vh.timestamp = (
            SELECT MAX(timestamp)
            FROM {schema}.validation_history
            WHERE fk_link = l.id_link
        )
    """
    data = await fetch_data(query=query, values={'statuses': REDIRECTION_STATUSES})
    return data

# Endpoint to retrieve data with client error statuses
@app.get('/Client_Error_URLs/4xx', response_model=List[StatusResponse])
async def get_client_error_statuses():
    query = f"""
        SELECT l.id_link, l.urlname, l.deprecated, l.consecutive_failures, l.link_type, l.link_size, l.last_modified, l.gis_capabilities, l.caps_last_checked,
               r.record_id, vh.status_code, vh.is_redirect, vh.error_message, vh.timestamp
        FROM {schema}.links l
        LEFT JOIN {schema}.records r ON l.fk_record = r.id
        JOIN {schema}.validation_history vh ON l.id_link = vh.fk_link
        WHERE vh.status_code = ANY(:statuses)
        AND l.consecutive_failures > 0
        AND vh.timestamp = (
            SELECT MAX(timestamp)
            FROM {schema}.validation_history
            WHERE fk_link = l.id_link
        )
    """
    data = await fetch_data(query=query, values={'statuses': CLIENT_ERROR_STATUSES})
    return data

# Endpoint to retrieve data with server error statuses
@app.get('/Server_Errors_URLs/5xx', response_model=List[StatusResponse])
async def get_server_error_statuses():
    query = f"""
        SELECT l.id_link, l.urlname, l.deprecated, l.consecutive_failures, l.link_type, l.link_size, l.last_modified, l.gis_capabilities, l.caps_last_checked,
               r.record_id, vh.status_code, vh.is_redirect, vh.error_message, vh.timestamp
        FROM {schema}.links l
        LEFT JOIN {schema}.records r ON l.fk_record = r.id
        JOIN {schema}.validation_history vh ON l.id_link = vh.fk_link
        WHERE vh.status_code = ANY(:statuses)
        AND l.consecutive_failures > 0
        AND vh.timestamp = (
            SELECT MAX(timestamp)
            FROM {schema}.validation_history
            WHERE fk_link = l.id_link
        )
    """
    data = await fetch_data(query=query, values={'statuses': SERVER_ERROR_STATUSES})
    return data

# Endpoint to retrieve data for a specific URL
@app.get('/status/{item:path}', response_model=List[StatusResponse])
async def get_status_for_url(item):
    query = f"""
        SELECT l.id_link, l.urlname, l.deprecated, l.consecutive_failures, l.link_type, l.link_size, l.last_modified, l.gis_capabilities, l.caps_last_checked,
               r.record_id, vh.status_code, vh.is_redirect, vh.error_message, vh.timestamp
        FROM {schema}.links l
        LEFT JOIN {schema}.records r ON l.fk_record = r.id
        JOIN {schema}.validation_history vh ON l.id_link = vh.fk_link
        WHERE l.urlname = :item
        AND vh.timestamp = (
            SELECT MAX(timestamp)
            FROM {schema}.validation_history
            WHERE fk_link = l.id_link
        )
    """
    data = await fetch_data(query=query, values={'item': item})
    return data

# Update the timeout endpoint to match other query structures
@app.get('/Timeout_URLs', response_model=List[TimeoutResponse])
async def get_timeout_urls():
    query = f"""
        SELECT l.id_link, l.urlname, l.deprecated, l.consecutive_failures, l.link_type, l.link_size, l.last_modified, l.gis_capabilities, l.caps_last_checked,
               r.record_id, vh.status_code, vh.is_redirect, vh.error_message, vh.timestamp
        FROM {schema}.links l
        LEFT JOIN {schema}.records r ON l.fk_record = r.id
        JOIN {schema}.validation_history vh ON l.id_link = vh.fk_link
        WHERE (vh.error_message ILIKE '%timed out%' OR vh.error_message ILIKE '%timeout%')
        AND vh.timestamp = (
            SELECT MAX(timestamp)
            FROM {schema}.validation_history
            WHERE fk_link = l.id_link
        )
    """
    data = await fetch_data(query=query)
    return data

@app.get('/Deprecated_URLs', response_model=List[LinkResponse])
async def get_deprecated_urls():
    query = f"""
        SELECT l.id_link, l.urlname, r.record_id, l.deprecated, l.consecutive_failures, l.link_type, l.link_size, l.last_modified, l.gis_capabilities, l.caps_last_checked
        FROM {schema}.links l
        LEFT JOIN {schema}.records r ON l.fk_record = r.id
        WHERE l.deprecated IS TRUE
    """
    data = await fetch_data(query=query)
    return data

@app.get('/Links_per_site', response_model=List[SiteLinkCount])
async def get_links_per_site(
    limit: int = Query(100, ge=1, le=10000, description="Maximum number of sites to return, largest first (default: 100)")
):
    """
    Total number of links per site (host), largest first.
    The host is grouped like the crawler does: lowercase, without a leading 'www.'.
    """
    query = f"""
        SELECT host,
               COUNT(*) AS total_links,
               COUNT(*) FILTER (WHERE deprecated IS TRUE) AS deprecated_links
        FROM (
            SELECT COALESCE(
                       regexp_replace(
                           lower(substring(urlname from '^[A-Za-z][A-Za-z0-9+.-]*://(?:[^@/]*@)?([^/:?#]+)')),
                           '^www\\.', ''),
                       'unknown') AS host,
                   deprecated
            FROM {schema}.links
        ) AS hosts
        GROUP BY host
        ORDER BY total_links DESC, host
        LIMIT :limit
    """
    data = await fetch_data(query=query, values={'limit': limit})
    return data

@app.get("/URL_status_history", response_model=List[StatusResponse])
async def get_url_status_history(
    url: str = Query(..., description="URL to get availability history"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of results (default: 100, min: 1, max: 1000)")
) -> List[StatusResponse]:
    query = f"""
        SELECT
            l.id_link,
            l.urlname,
            l.deprecated,
            r.record_id,
            l.consecutive_failures,
            l.link_type,
            l.link_size,
            l.last_modified,
            l.gis_capabilities, l.caps_last_checked,
            vh.status_code,
            vh.is_redirect,
            vh.error_message,
            vh.timestamp
        FROM
            {schema}.links l
        LEFT JOIN {schema}.records r ON l.fk_record = r.id
        JOIN {schema}.validation_history vh ON l.id_link = vh.fk_link
        WHERE
            l.urlname = :url
        ORDER BY
            vh.timestamp DESC
        LIMIT :limit
    """

    try:
        results = await fetch_data(query=query, values={'url': url, 'limit': limit})
        logger.info(f"Query returned {len(results)} results for URL: {url}")

        response_data = [StatusResponse(**dict(row)) for row in results]

        return response_data
    except Exception as e:
        logger.error(f"Error occurred while fetching URL status history: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to fetch URL status history")

# Start the application
@app.on_event('startup')
async def startup():
    try:
        await database.connect()
        if os.environ.get("POSTGRES_SCHEMA"):
            await database.execute(query=f"SET search_path TO {os.environ.get('POSTGRES_SCHEMA')},public;")
    except Exception as e:
        raise HTTPException(status_code=500, detail="Database connection failed") from e

@app.on_event('shutdown')
async def shutdown():
    try:
        await database.disconnect()
    except Exception as e:
        raise HTTPException(status_code=500, detail="Database disconnection failed") from e
