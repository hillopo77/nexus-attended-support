"""Run the single-process Nexus service on Render."""
import os

import uvicorn

from main import create_app

if __name__ == "__main__":
    origin = os.environ["RENDER_EXTERNAL_URL"]
    app = create_app(public_origin=origin)
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "10000")),
        ws_max_size=65536,
        access_log=False,
        proxy_headers=False,
    )
