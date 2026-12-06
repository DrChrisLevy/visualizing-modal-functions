"""Open the page of the deployed app in a browser.

    python open.py [port]

The app's URL only answers requests that carry a Modal proxy token, which a browser
cannot send. This listens on http://localhost:8765 (or the port given) and passes
every request on to the app, adding the token from the environment variables
MODAL_PROXY_TOKEN_ID and MODAL_PROXY_TOKEN_SECRET. Create a token at
https://modal.com/settings/proxy-auth-tokens.

A request that would change something is refused when the browser says another
website sent it, so no other page open in the browser can reach the app through this.
"""

import http.client
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import modal

from viz import app

DEFAULT_PORT = 8765


class Forwarder(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    app_host = ""

    def do_GET(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        request = http.client.HTTPSConnection(self.app_host, timeout=600)
        request.request(
            self.command,
            self.path,
            body=body or None,
            headers={
                "Modal-Key": os.environ["MODAL_PROXY_TOKEN_ID"],
                "Modal-Secret": os.environ["MODAL_PROXY_TOKEN_SECRET"],
                "Content-Type": self.headers.get("Content-Type", ""),
            },
        )
        response = request.getresponse()

        self.send_response(response.status)
        self.send_header("Content-Type", response.getheader("Content-Type", "text/plain"))
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        while chunk := response.read1(65536):  # passed on as it arrives, so the live stream stays live
            self.wfile.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
            self.wfile.flush()
        self.wfile.write(b"0\r\n\r\n")

    def do_POST(self):
        # Browsers say where a request came from. Programs that are not browsers do not, and may pass.
        if self.headers.get("Sec-Fetch-Site", "same-origin") != "same-origin":
            self.send_error(403, "Only the page itself may change settings")
            return
        self.do_GET()

    def log_message(self, *args):
        pass


def main():
    if not {"MODAL_PROXY_TOKEN_ID", "MODAL_PROXY_TOKEN_SECRET"} <= os.environ.keys():
        sys.exit("Set MODAL_PROXY_TOKEN_ID and MODAL_PROXY_TOKEN_SECRET first. The top of this file says how.")
    port = int(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_PORT
    url = modal.Function.from_name(app.name, "web").get_web_url()
    Forwarder.app_host = urlparse(url).netloc
    print(f"http://localhost:{port}  ->  {url}")
    ThreadingHTTPServer(("localhost", port), Forwarder).serve_forever()


if __name__ == "__main__":
    main()
