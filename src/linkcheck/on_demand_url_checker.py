import asyncio
import aiohttp
import ipaddress, socket
from datetime import datetime
from typing import Dict, Any, Optional
from urllib.parse import urlparse, parse_qs
from .ogc_services import process_ogc_links

# Configuration constants
TIMEOUT = 5
USERAGENT = 'Soilwise Link Liveliness assessment v0.1.0'

def is_public(url):
    try:
        host = urlparse(url).hostname
        ips = {info[4][0] for info in socket.getaddrinfo(host, None)}
        return all(ipaddress.ip_address(ip).is_global for ip in ips)
    except Exception:
        return False

class AsyncURLChecker:
    """Async URL checker that handles single URL validation"""
    
    def __init__(self, timeout=TIMEOUT):
        self.timeout = timeout
        self.session = None

    async def __aenter__(self):
        connector = aiohttp.TCPConnector()
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers={'User-Agent': USERAGENT}
        )
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self.session:
            await self.session.close()

    async def check_url(self, url: str, check_ogc_capabilities: bool = True) -> Dict[str, Any]:
        """
        Check a single URL asynchronously with optional OGC capabilities detection
        """
        try:
            if not is_public(url):
                raise ValueError("URL is not public or reachable")
            # First try HEAD request
            async with self.session.head(url, allow_redirects=True) as response:
                if response.status >= 400:
                    # If HEAD fails, try GET
                    async with self.session.get(url, allow_redirects=True) as get_response:
                        result = await self._process_response(get_response, url)
                else:
                    result = await self._process_response(response, url)
            
            # Check OGC capabilities if requested and URL is valid
            if check_ogc_capabilities and result['valid']:
                ogc_capabilities = self._check_ogc_capabilities(url)
                result['gis_capabilities'] = ogc_capabilities
            else:
                result['gis_capabilities'] = None
                
            return result
                    
        except asyncio.TimeoutError:
            return {
                'url': url,
                'error': 'Request timeout',
                'status_code': None,
                'is_redirect': None,
                'valid': False,
                'content_type': None,
                'content_size': None,
                'last_modified': None,
                'final_url': url,
                'gis_capabilities': None
            }
        except Exception as e:
            return {
                'url': url,
                'error': str(e),
                'status_code': None,
                'is_redirect': None,
                'valid': False,
                'content_type': None,
                'content_size': None,
                'last_modified': None,
                'final_url': url,
                'gis_capabilities': None
            }

    async def _process_response(self, response, original_url: str) -> Dict[str, Any]:
        """Process HTTP response and extract relevant information"""
        content_type = response.headers.get('content-type', '').split(';')[0]
        last_modified = response.headers.get('last-modified')
        
        # Get content size from headers
        content_size = None
        if 'content-length' in response.headers:
            content_size = int(response.headers['content-length'])
        elif 'content-range' in response.headers:
            range_header = response.headers['content-range']
            if 'bytes' in range_header and '/' in range_header:
                content_size = int(range_header.split('/')[-1])

        return {
            'url': original_url,
            'status_code': response.status,
            'is_redirect': str(response.url) != original_url,
            'valid': 200 <= response.status < 400,
            'content_type': content_type,
            'content_size': content_size,
            'last_modified': last_modified,
            'final_url': str(response.url)
        }

    def _check_ogc_capabilities(self, url: str) -> Optional[Dict[str, Any]]:
        """
        Check if URL is an OGC service and get its capabilities using the function defined in ogc_services.py
        """
        try:
            # Detect service type from URL
            service_type = self._detect_service_type(url)
            
            if service_type:
                # Use existing process_ogc_links function
                # Pass None for layer name and metadata ID since we're just checking capabilities
                caps = process_ogc_links(url, service_type, [{'record_id': None, 'name': None}])
                capabilities = caps.get(None) if caps else None
                return capabilities
            
            return None
            
        except Exception as e:
            # If OGC capabilities check fails, don't fail the entire URL check
            print(f"OGC capabilities check failed for {url}: {e}")
            return None

    def _detect_service_type(self, url: str) -> Optional[str]:
        """Detect OGC service type from URL"""
        if not url:
            return None
        
        url_lower = url.lower()
        
        # Check for OGC API patterns in URL
        is_ogcapi_url = any(pattern in url_lower for pattern in [
            '/ogc/features', '/ogcapi', '/api/features'
        ])
        
        if is_ogcapi_url:
            return 'ogcapi'
        
        # Check for service parameter in query string
        parsed_url = urlparse(url)
        query_params = parse_qs(parsed_url.query)
        if 'service' in query_params:
            service = query_params['service'][0].lower()
            if service in ['wms', 'wmts', 'wfs', 'wcs']:
                return service
        
        # Check URL path for service indicators
        if '/wms' in url_lower:
            print(f"Detected WMS service in URL: {url}")
            return 'wms'
        elif '/wmts' in url_lower:
            print(f"Detected WMTS service in URL: {url}")
            return 'wmts'
        elif '/wfs' in url_lower:
            print(f"Detected WFS service in URL: {url}")
            return 'wfs'
        elif '/wcs' in url_lower:
            print(f"Detected WCS service in URL: {url}")
            return 'wcs'
        
        # No clear indication found
        return None


def diagnose_link_status(result: Dict[str, Any]) -> str:
    """Provide detailed diagnosis of link issues"""
    if result['valid']:
        return 'Link is ok'
    
    status_code = result.get('status_code')
    error = result.get('error', '')
    
    if status_code:
        if status_code == 404:
            return 'Resource not found (404) - URL may be broken or resource moved'
        elif status_code == 403:
            return 'Access forbidden (403) - May require authentication or IP restrictions'
        elif status_code == 500:
            return 'Server error (500) - Service may be temporarily down'
        elif status_code == 503:
            return 'Service unavailable (503) - Server overloaded or maintenance'
        elif 400 <= status_code < 500:
            return f'Client error ({status_code}) - Check URL format and parameters'
        elif 500 <= status_code < 600:
            return f'Server error ({status_code}) - Remote server issue'
    
    if 'timeout' in error.lower():
        return 'Connection timeout - Server not responding or very slow'
    elif 'connection' in error.lower():
        return 'Connection failed - Server may be down or unreachable'
    elif 'ssl' in error.lower():
        return 'SSL/TLS error - Certificate issue or protocol mismatch'
    elif 'name' in error.lower():
        return 'DNS resolution failed - Domain name not found'
    
    return f'Unknown error: {error}'
