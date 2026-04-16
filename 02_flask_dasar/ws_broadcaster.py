"""
Lightweight WebSocket scraper broadcaster for the Flask demo folder.
Run alongside the Flask app; clients connect to receive scrape updates.
"""
import asyncio
import json
from datetime import datetime

import requests
from bs4 import BeautifulSoup
import websockets

HOST = 'localhost'
PORT = 8766
SCRAPE_INTERVAL = 12
TARGET_URL = 'https://example.com/'

connected = set()

def scrape_target():
    try:
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"}
        r = requests.get(TARGET_URL, timeout=8, headers=headers)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, 'html.parser')
        title = soup.title.string.strip() if soup.title and soup.title.string else ''
        return {'url': TARGET_URL, 'title': title, 'timestamp': datetime.utcnow().isoformat() + 'Z'}
    except Exception as e:
        return {'url': TARGET_URL, 'error': str(e), 'timestamp': datetime.utcnow().isoformat() + 'Z'}

async def notify_all(msg):
    if not connected:
        return
    data = json.dumps(msg)
    await asyncio.gather(*(ws.send(data) for ws in connected), return_exceptions=True)

async def scraper_loop():
    while True:
        data = scrape_target()
        await notify_all({'type': 'scrape_update', 'data': data})
        await asyncio.sleep(SCRAPE_INTERVAL)

async def handler(ws, path=None):
    addr = getattr(ws, 'remote_address', None)
    print('Client connected', addr)
    connected.add(ws)
    try:
        # immediate non-blocking welcome scrape
        try:
            data = await asyncio.to_thread(scrape_target)
            await ws.send(json.dumps({'type': 'welcome', 'data': data}))
        except Exception:
            pass

        async for _ in ws:
            pass
    except websockets.ConnectionClosed:
        pass
    finally:
        connected.discard(ws)
        print('Client disconnected', addr)

async def _main_async():
    server = await websockets.serve(handler, HOST, PORT)
    asyncio.create_task(scraper_loop())
    print(f'Listening ws://{HOST}:{PORT} - scraping {TARGET_URL}')
    await asyncio.Future()

def main():
    try:
        asyncio.run(_main_async())
    except KeyboardInterrupt:
        print('\nStopping')

if __name__ == '__main__':
    main()
