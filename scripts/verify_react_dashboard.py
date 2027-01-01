"""Read-only smoke check of React assets, proxy and recorded warehouse data."""
import argparse
import json
import re
from urllib.error import HTTPError
from urllib.request import urlopen


def verify(base):
    def fetch(path):
        with urlopen(base.rstrip('/') + path, timeout=20) as response:
            return response.read(), response.headers

    body, headers = fetch('/')
    html = body.decode()
    if 'Gridline' not in html or 'type="module"' not in html:
        raise ValueError('React shell is not served')
    if headers.get('X-Content-Type-Options') != 'nosniff' or not headers.get('Content-Security-Policy'):
        raise ValueError('Expected response headers are absent')
    scripts = re.findall(r'<script[^>]+src="([^"]+)"', html)
    if not scripts:
        raise ValueError('No bundled JavaScript entry')
    for script in scripts:
        if not script.startswith('/assets/'):
            raise ValueError('Unexpected external script dependency')
        data, asset_headers = fetch(script)
        if not data or 'immutable' not in asset_headers.get('Cache-Control', ''):
            raise ValueError('Bundled asset or cache policy unavailable')
    health = json.loads(fetch('/healthz')[0])
    if health.get('service') != 'react-dashboard':
        raise ValueError('React health endpoint is not available')
    latest_raw, api_headers = fetch('/api/v1/demand/latest')
    latest = json.loads(latest_raw)
    if 'no-store' not in api_headers.get('Cache-Control', ''):
        raise ValueError('API response must not be cached')
    if latest['data'] is not None and latest.get('mode') != 'real':
        raise ValueError('Unexpected business data mode')
    summary = json.loads(fetch('/api/v1/platform/summary')[0])['data']
    if summary['observations'] != summary['distinct_keys']:
        raise ValueError('Warehouse business keys are not unique')
    services = json.loads(fetch('/api/v1/services/status')[0])
    if len(services['data']) != 9 or services['scope'] != 'network_and_reported_health_only':
        raise ValueError('Unexpected service observation contract')
    catalog = json.loads(fetch('/api/v1/catalog')[0])
    forecasts = json.loads(fetch('/api/v1/forecasts/latest')[0])
    try:
        fetch('/api/v1/not-a-real-endpoint')
    except HTTPError as error:
        if error.code != 404:
            raise
    else:
        raise ValueError('Unknown API route incorrectly returned the SPA')
    return {'status':'verified', 'scope':'http_shell_assets_proxy_and_recorded_data',
            'observations':summary['observations'], 'distinct_keys':summary['distinct_keys'],
            'services':len(services['data']), 'catalog_assets':len(catalog['assets']),
            'published_forecasts':len(forecasts['data']),
            'forecast_expected_slots':forecasts['run']['expected_slots'] if forecasts['run'] else None,
            'browser_interactions':'validated separately'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', default='http://127.0.0.1:18502')
    args = parser.parse_args()
    print(json.dumps(verify(args.base_url)))
