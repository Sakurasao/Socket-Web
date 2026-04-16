Project: WebSocket Scraper Integration

- NIM: 241080200112
- Nama: Fadhlullah Hanif Nur C
- Kelas: A2

Overview
--------
This folder contains a simple static socket server and a new WebSocket broadcaster
(`ws_broadcaster.py`) that periodically scrapes a website and broadcasts JSON updates
to connected clients. A sample client page is available at `/ws_client.html`.

Run
---
1. Install dependencies (recommended to use a virtualenv):

```powershell
python -m pip install -r requirements.txt
```

2. Start the WebSocket broadcaster:

```powershell
python ws_broadcaster.py
```

3. Open the static server from this folder (optional) to serve the client page, or open
`01_web_server_socket/www/ws_client.html` directly in a browser and click Connect.

Notes
-----
- Default scrape target is `https://example.com/`. Change `TARGET_URL` in
  `ws_broadcaster.py` if you want to scrape another site.
- The broadcaster runs on `ws://localhost:8765` by default.
