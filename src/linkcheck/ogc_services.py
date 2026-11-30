from owslib.wms import WebMapService
from owslib.wmts import WebMapTileService
from owslib.wfs import WebFeatureService
from owslib.wcs import WebCoverageService
from owslib.ogcapi.features import Features

def process_ogc_links(url, ltype, records):
    def extract_metadata_urls(urls):
        """Helper to extract metadata URLs"""
        if not urls:
            return []
        metadata_urls = []
        for mu in urls:
            if isinstance(mu, dict) and 'url' in mu:
                metadata_urls.append(mu['url'])
            elif hasattr(mu, 'url'):
                metadata_urls.append(mu.url)
            else:
                metadata_urls.append(str(mu))
        return metadata_urls

    match ltype:
        case 'wms':
            try:
                wms = WebMapService(url, version='1.3.0')
            except Exception as e:
                print(f"Error getting WMS capabilities at {url}: {e}")
                return None
            result = {}
            for r in records:
                lname, md_id = r['name'], r['record_id']
                try:
                    layer = None
                    if lname is not None and lname in wms.contents:
                        layer = wms.contents[lname]
                    else:
                        # Search by metadata URL
                        for l in wms.contents.values():
                            if getattr(l, 'metadataUrls', None):
                                urls = extract_metadata_urls(l.metadataUrls)
                                if md_id and any(md_id.lower() in u.lower() for u in urls):
                                    layer = l
                                    break
                        # Only try to match by title if lname is not None
                        if not layer and lname:
                            for l in wms.contents.values():
                                if getattr(l, 'title', None) and l.title.lower() == lname.lower():
                                    layer = l
                                    break

                    if not layer and lname is None:
                        # No layer found and no name → service-level info
                        ident = getattr(wms, 'identification', None)
                        result[md_id] = {
                            'service_type': 'wms',
                            'layer_name': None,
                            'queryable': None,
                            'layer_all': list(wms.contents),
                            'title': getattr(ident, 'title', None),
                            'abstract': getattr(ident, 'abstract', None),
                            'keywords': [],
                            'bbox': None,
                            'bbox_wgs84': None,
                            'crs4326': None,
                            'crs3857': None,
                            'styles': [],
                            'metadata_urls': []
                        }
                    else:
                        result[md_id] = {
                            'service_type': 'wms',
                            'layer_name': layer.name if layer else None,
                            'queryable': True if (layer and layer.queryable == 1) else False,
                            'layer_all': list(wms.contents),
                            'title': layer.title if layer else None,
                            'abstract': layer.abstract if layer else None,
                            'keywords': list(layer.keywords) if hasattr(layer, 'keywords') else [],
                            'bbox': layer.boundingBox if hasattr(layer, 'boundingBox') else None,
                            'bbox_wgs84': getattr(layer, 'boundingBoxWGS84', None),
                            'crs4326': ('EPSG:4326' in list(layer.crsOptions) if hasattr(layer, 'crsOptions') else []),
                            'crs3857': ('EPSG:3857' in list(layer.crsOptions) if hasattr(layer, 'crsOptions') else []),
                            'styles': list(layer.styles.keys()) if hasattr(layer, 'styles') else [],
                            'metadata_urls': extract_metadata_urls(layer.metadataUrls) if hasattr(layer, 'metadataUrls') else []
                        }
                except Exception as e:
                    print(f"Error matching WMS layer at {url} for {md_id}: {e}")
                    result[md_id] = None
            return result

        case 'wmts':
            try:
                wmts = WebMapTileService(url)
            except Exception as e:
                print(f"Error getting WMTS capabilities at {url}: {e}")
                return None
            
            result = {}
            for r in records:
                lname, md_id = r['name'], r['record_id']
                try:
                    layer = None
                    if lname in list(wmts.contents):
                        layer = wmts.contents[lname]
                    elif len(wmts.contents) == 1:
                        layer = list(wmts.contents.values())[0]
                    else:
                        if lname:
                            for l in wmts.contents.values():
                                if getattr(l, 'title', None) and l.title.lower() == lname.lower():
                                    layer = l
                                    break

                    result[md_id] = {
                        'service_type': 'wmts',
                        'layer_name': layer.name if layer else None,
                        'layer_all': list(wmts.contents),
                        'title': layer.title if layer else None,
                        'abstract': layer.abstract if hasattr(layer, 'abstract') else None,
                        'bbox': layer.boundingBoxWGS84 if hasattr(layer, 'boundingBoxWGS84') else None,
                        'bbox_wgs84': getattr(layer, 'boundingBoxWGS84', None),
                        'formats': list(layer.formats) if hasattr(layer, 'formats') else [],
                        'tilematrixsets': list(layer.tilematrixsets) if hasattr(layer, 'tilematrixsets') else [],
                        'metadata_urls': extract_metadata_urls(layer.metadataUrls) if hasattr(layer, 'metadataUrls') else []
                    }
                except Exception as e:
                    print(f"Error matching WMTS layer at {url} for {md_id}: {e}")
                    result[md_id] = None
            return result
            
        case 'wfs':
            try:
                wfs = WebFeatureService(url=url, version='2.0.0')
            except Exception as e:
                print(f"Error getting WFS capabilities at {url}: {e}")
                return None

            result = {}
            for r in records:
                lname, md_id = r['name'], r['record_id']
                try:
                    feature = None
                    if lname in wfs.contents:
                        feature = wfs.contents[lname]
                    elif len(wfs.contents) == 1:
                        feature = list(wfs.contents.values())[0]
                    else:
                        # Search by metadata URLs
                        for f in wfs.contents.values():
                            if getattr(f, 'metadataUrls', None):
                                urls = extract_metadata_urls(f.metadataUrls)
                                if md_id and any(md_id.lower() in u.lower() for u in urls):
                                    feature = f
                                    break
                        # If still no match and lname is provided, try matching by title
                        if not feature and lname:
                            for f in wfs.contents.values():
                                if getattr(f, 'title', None) and f.title.lower() == lname.lower():
                                    feature = f
                                    break

                    result[md_id] = {
                        'service_type': 'wfs',
                        'layer_name': feature.id if feature else None,
                        'layer_all': list(wfs.contents),
                        'title': feature.title if feature else None,
                        'abstract': feature.abstract if (feature and hasattr(feature, 'abstract')) else None,
                        'keywords': list(feature.keywords) if (feature and hasattr(feature, 'keywords')) else [],
                        'bbox': feature.boundingBox if (feature and hasattr(feature, 'boundingBox')) else None,
                        'bbox_wgs84': getattr(feature, 'boundingBoxWGS84', None),
                        'crs4326': ('EPSG:4326' in list(feature.crsOptions) if (feature and hasattr(feature, 'crsOptions')) else []),
                        'crs3857': ('EPSG:3857' in list(feature.crsOptions) if (feature and hasattr(feature, 'crsOptions')) else []),
                        'metadata_urls': extract_metadata_urls(feature.metadataUrls) if (feature and hasattr(feature, 'metadataUrls')) else []
                    }
                except Exception as e:
                    print(f"Error matching WFS layer at {url} for {md_id}: {e}")
                    result[md_id] = None
            return result

        case 'wcs':
            try:
                wcs = WebCoverageService(url, version='2.0.1')
            except Exception as e:
                print(f"Error getting WCS capabilities at {url}: {e}")
                return None

            result = {}
            for r in records:
                lname, md_id = r['name'], r['record_id']
                try:
                    coverage = None
                    if lname in wcs.contents:
                        coverage = wcs.contents[lname]
                    elif len(wcs.contents) == 1:
                        coverage = list(wcs.contents.values())[0]
                    else:
                        # Search by metadata URLs
                        for c in wcs.contents.values():
                            if getattr(c, 'metadataUrls', None):
                                urls = extract_metadata_urls(c.metadataUrls)
                                if md_id and any(md_id.lower() in u.lower() for u in urls):
                                    coverage = c
                                    break
                        # If still no match and lname is provided, try matching by title
                        if not coverage and lname:
                            for c in wcs.contents.values():
                                if getattr(c, 'title', None) and c.title.lower() == lname.lower():
                                    coverage = c
                                    break

                    result[md_id] = {
                        'service_type': 'wcs',
                        'layer_name': coverage.id if coverage else None,
                        'layer_all': list(wcs.contents),
                        'title': coverage.title if coverage else None,
                        'abstract': coverage.abstract if (coverage and hasattr(coverage, 'abstract')) else None,
                        'keywords': list(coverage.keywords) if (coverage and hasattr(coverage, 'keywords')) else [],
                        'bbox': coverage.boundingBox if (coverage and hasattr(coverage, 'boundingBox')) else None,
                        'bbox_wgs84': getattr(coverage, 'boundingBoxWGS84', None),
                        'supported_formats': list(coverage.supportedFormats) if (coverage and hasattr(coverage, 'supportedFormats')) else [],
                        'metadata_urls': extract_metadata_urls(coverage.metadataUrls) if (coverage and hasattr(coverage, 'metadataUrls')) else []
                    }
                except Exception as e:
                    print(f"Error matching WCS layer at {url} for {md_id}: {e}")
                    result[md_id] = None
            return result

        case 'ogcapi':
            try:
                url_lname = None
                if 'collections/' in url:
                    url_lname = url.split('collections/').pop().split('/')[0].split('?')[0].split('#')[0] or None
                    url = url.split('collections/')[0]
                oaf = Features(url)
                lyrs = oaf.collections()['collections']
                ls_lyrs = [l['id'] for l in lyrs]
            except Exception as e:
                print(f"Error getting OGC API collection at {url}: {e}")
                return None

            result = {}
            for r in records:
                lname, md_id = url_lname or r['name'], r['record_id']   # collection in URL wins, as before
                try:
                    collection = None
                    if len(ls_lyrs) == 1:
                        collection = lyrs[0]
                    else:
                        for l in lyrs:
                            if lname and (lname == l.get('id') or lname.lower() == (l.get('title') or '').lower()):
                                collection = l
                                break
                            # todo: check metadata link matches md_id

                    result[md_id] = {
                        'service_type': 'ogcapi',
                        'layer_name': collection.get('id') if collection else None,
                        'layer_all': ls_lyrs,
                        'title': collection.get('title') if collection else None,
                        'abstract': collection.get('description') if collection else None,
                        'bbox': collection.get('extent', {}).get('spatial', {}).get('bbox') if collection else None,
                        'bbox_wgs84': (collection.get('extent', {}).get('spatial', {}).get('bbox') or [None])[0] if collection else None,
                        'crs': collection.get('crs') if collection else None
                    }
                except Exception as e:
                    print(f"Error matching OGC API collection at {url} for {md_id}: {e}")
                    result[md_id] = None
            return result
