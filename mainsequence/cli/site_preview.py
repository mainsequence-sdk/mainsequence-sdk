"""Serve a built static site on this computer, to look at it before a push.

The platform serves a site's output folder in a fixed order, and this server
follows the same one: the exact file, then `<path>/index.html`, then
`<path>.html` for a path without an extension, then, in `spa` routing, the
entry file for a page request, then, in `static` routing, the site's own
`404.html` with status 404. It never lists a folder.

It is a preview, not the platform's server: the site is served on its own,
outside Command Center, on this computer only.
"""

from __future__ import annotations

import mimetypes
import pathlib
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def resolve_site_file(
    directory: pathlib.Path,
    url_path: str,
    *,
    routing_mode: str | None,
    spa_entry_file: str | None,
    page_request: bool,
) -> tuple[pathlib.Path | None, int]:
    """The file that answers `url_path` and its status, or (None, 404)."""
    root = directory.resolve()

    def inside(relative: str) -> pathlib.Path | None:
        candidate = (root / relative).resolve() if relative else root
        if candidate != root and not candidate.is_relative_to(root):
            return None
        return candidate if candidate.is_file() else None

    path = urllib.parse.unquote(url_path.split("?", 1)[0].split("#", 1)[0])
    segments = [segment for segment in path.split("/") if segment != ""]
    unsafe = "\\" in path or "\x00" in path or any(s in (".", "..") for s in segments)
    if not unsafe:
        relative = "/".join(segments)
        candidates = [relative] if relative else []
        candidates.append(f"{relative}/index.html" if relative else "index.html")
        if relative and "." not in segments[-1]:
            candidates.append(f"{relative}.html")
        for candidate in candidates:
            found = inside(candidate)
            if found is not None:
                return found, HTTPStatus.OK
    if routing_mode == "spa" and page_request and spa_entry_file:
        found = inside(spa_entry_file.lstrip("/"))
        if found is not None:
            return found, HTTPStatus.OK
    if routing_mode == "static":
        found = inside("404.html")
        if found is not None:
            return found, HTTPStatus.NOT_FOUND
    return None, HTTPStatus.NOT_FOUND


def make_site_server(
    directory: pathlib.Path,
    *,
    routing_mode: str | None,
    spa_entry_file: str | None,
    port: int | None = None,
) -> ThreadingHTTPServer:
    """A server of `directory` on this computer only. Without `port`, a free one is taken."""

    class _Handler(BaseHTTPRequestHandler):
        def _answer(self, *, body: bool) -> None:
            found, status = resolve_site_file(
                directory,
                self.path,
                routing_mode=routing_mode,
                spa_entry_file=spa_entry_file,
                page_request="text/html" in (self.headers.get("Accept") or ""),
            )
            if found is None:
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            content = found.read_bytes()
            self.send_response(status)
            self.send_header(
                "Content-Type", mimetypes.guess_type(found.name)[0] or "application/octet-stream"
            )
            self.send_header("Content-Length", str(len(content)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if body:
                self.wfile.write(content)

        def do_GET(self) -> None:  # noqa: N802
            self._answer(body=True)

        def do_HEAD(self) -> None:  # noqa: N802
            self._answer(body=False)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer(("127.0.0.1", port or 0), _Handler)


def serve_site(server: ThreadingHTTPServer) -> None:
    """Answer requests until the person presses Ctrl+C."""
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
