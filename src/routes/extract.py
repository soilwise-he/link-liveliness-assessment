from typing import List, Optional
from concurrent.futures import ThreadPoolExecutor
from fastapi import APIRouter
from pydantic import BaseModel
import requests
from owslib.util import ServiceException
from owslib.etree import etree
from linkcheck.ogc_services import process_ogc_links, detect_service_type, clean_bbox
from linkcheck.version import MODULE_VERSION

# Spec: follow at most 10 redirects. owslib calls requests without a session we can
# configure, so lower the requests default (30) for this process.
requests.sessions.DEFAULT_REDIRECT_LIMIT = 10

# Endpoints used by the orchestrator. Stateless: no database required.
router = APIRouter(tags=["orchestrator"])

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

def failed(link, status, e):
    return {'url': link.url, 'status': status, 'extents': [], 'message': str(e)}

def process_links(record_id, link):
    try:
        ltype = detect_service_type(link.url, link.format)
        caps = process_ogc_links(link.url, ltype, link.name, record_id, raise_errors=True) if ltype else None
        bbox = clean_bbox(caps['bbox_wgs84']) if caps and caps.get('bbox_wgs84') else None
    # Broken URL, redirect loop or invalid JSON: retrying won't help
    except (requests.exceptions.MissingSchema,
        requests.exceptions.InvalidURL,
        requests.exceptions.InvalidSchema,
        requests.exceptions.TooManyRedirects,
        requests.exceptions.InvalidJSONError) as e:
        return failed(link, 'no_extent', e)
    # HTTP error: 429 and 5xx are temporary, other codes (404, 410...) are final
    except requests.exceptions.HTTPError as e:
        code = getattr(e.response, 'status_code', None)
        status = 'unreachable' if code is None or code == 429 or code >= 500 else 'no_extent'
        return failed(link, status, e)
    # Timeout, connection refused...
    except requests.exceptions.RequestException as e:
        return failed(link, 'unreachable', e)
    # Service answered with an error or something that isn't valid capabilities
    # (owslib: ServiceException for 400/401/403, XML parse error, RuntimeError for OGC API non-2xx)
    except (ServiceException, etree.XMLSyntaxError, RuntimeError) as e:
        return failed(link, 'no_extent', e)
    # Anything else is a failure in our own code: the orchestrator retries it
    except Exception as e:
        return failed(link, 'module_error', e)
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
        
@router.post('/v1/extract')
def extract_ogc_links(request: ExtractRequest):
    with ThreadPoolExecutor(max_workers=10) as pool:
        jobs = [(r.record_id, [pool.submit(process_links, r.record_id, l) for l in r.links])
            for r in request.records]
        results = [{'record_id': rid, 'links': [f.result() for f in fs]} for rid, fs in jobs]
    return {'module_version': MODULE_VERSION, 'results': results}
