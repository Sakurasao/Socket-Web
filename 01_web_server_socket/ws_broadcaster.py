"""
WebSocket broadcaster that periodically scrapes a website and broadcasts
results to all connected WebSocket clients.

Usage:
    python ws_broadcaster.py

Requirements: websockets, requests, beautifulsoup4
"""
import asyncio
import json
import time
from datetime import datetime

import requests
from bs4 import BeautifulSoup
import websockets

HOST = 'localhost'
PORT = 8765
SCRAPE_INTERVAL = 10  # seconds

TARGET_URL = 'https://azurlane.koumakan.jp/wiki/Azur_Lane_Wiki'

connected = set()

def scrape_target():
    """Scrape the target URL and return a dict with extracted info."""
    try:
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"}
        resp = requests.get(TARGET_URL, timeout=8, headers=headers)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, 'html.parser')
        title = soup.title.string.strip() if soup.title and soup.title.string else ''
        h1 = ''
        h1_tag = soup.find('h1')
        if h1_tag and h1_tag.text:
            h1 = h1_tag.text.strip()

        return {
            'url': TARGET_URL,
            'title': title,
            'h1': h1,
            'timestamp': datetime.utcnow().isoformat() + 'Z'
        }
    except Exception as e:
        return {
            'url': TARGET_URL,
            'error': str(e),
            'timestamp': datetime.utcnow().isoformat() + 'Z'
        }

async def notify_all(message_text: str):
    if not connected:
        return
    message = json.dumps(message_text)
    await asyncio.wait([ws.send(message) for ws in connected])

async def scraper_loop():
    while True:
        data = scrape_target()
        await notify_all({'type': 'scrape_update', 'data': data})
        await asyncio.sleep(SCRAPE_INTERVAL)

async def handler(websocket, path=None):
    # Register client (compat: some websockets versions call handler(conn), others handler(conn, path))
    addr = getattr(websocket, 'remote_address', None)
    print(f"Client connected: {addr}")
    connected.add(websocket)
    try:
        # Send immediate scrape result (non-blocking) so client sees data right away
        try:
            data = await asyncio.to_thread(scrape_target)
            await websocket.send(json.dumps({'type': 'welcome', 'data': data}))
        except Exception:
            pass

        # Keep the connection open; ignore incoming messages
        async for _ in websocket:
            pass
    except websockets.ConnectionClosed:
        pass
    finally:
        connected.discard(websocket)
        print(f"Client disconnected: {addr}")

async def _main_async():
    server = await websockets.serve(handler, HOST, PORT)
    # start scraper task
    asyncio.create_task(scraper_loop())
    print('=' * 60)
    print(' WebSocket Scraper Broadcaster')
    print(f' Listening on ws://{HOST}:{PORT}')
    print(f' Scraping: {TARGET_URL} every {SCRAPE_INTERVAL}s')
    print('=' * 60)
    # Run until cancelled
    await asyncio.Future()

def main():
    try:
        asyncio.run(_main_async())
    except KeyboardInterrupt:
        print('\nShutting down...')

if __name__ == '__main__':
    main()
