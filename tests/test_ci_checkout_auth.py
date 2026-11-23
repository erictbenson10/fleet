"""CI clones private repositories through the runners' internal Gitea endpoint."""

import base64
import os
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import yaml


def test_checkout_authenticates_private_git_without_persisting_token(tmp_path):
    def git(*args, cwd=None):
        return subprocess.check_output(["git", *args], cwd=cwd, text=True, stderr=subprocess.DEVNULL).strip()

    source = tmp_path / "source"
    source.mkdir()
    git("init", "-q", cwd=source)
    (source / "hello").write_text("hello")
    git("add", "hello", cwd=source)
    git("-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "-qm", "initial", cwd=source)
    sha = git("rev-parse", "HEAD", cwd=source)
    root = tmp_path / "repos"
    (root / "org").mkdir(parents=True)
    git("clone", "--bare", str(source), str(root / "org/repo.git"))
    token = "job-token-for-private-checkout"
    expected = "Basic " + base64.b64encode(("x-access-token:" + token).encode()).decode()
    authorized = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.serve_git()

        def do_POST(self):
            self.serve_git()

        def serve_git(self):
            if self.headers.get("Authorization") != expected:
                # Model a Git server that conceals private repos with 404; there
                # is no 401 challenge to trigger a lazy credential helper.
                self.send_error(404)
                return
            authorized.append(self.command)
            url = urlsplit(self.path)
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            env = dict(
                os.environ,
                GIT_PROJECT_ROOT=str(root),
                GIT_HTTP_EXPORT_ALL="1",
                PATH_INFO=url.path,
                QUERY_STRING=url.query,
                REQUEST_METHOD=self.command,
                CONTENT_TYPE=self.headers.get("Content-Type", ""),
                REMOTE_USER="test",
            )
            result = subprocess.run(["git", "http-backend"], input=body, capture_output=True, env=env, check=True)
            headers, response = result.stdout.split(b"\r\n\r\n", 1)
            self.send_response(200)
            for line in headers.decode().split("\r\n"):
                key, value = line.split(":", 1)
                self.send_header(key, value.strip())
            self.end_headers()
            self.wfile.write(response)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        workflow = yaml.safe_load((Path(__file__).parents[1] / ".gitea/workflows/ci.yml").read_text())
        job = workflow["jobs"]["fleet-ci"]
        assert job["permissions"]["contents"] == "read"
        step = job["steps"][0]
        assert step["env"]["CHECKOUT_TOKEN"] == "${{ github.token }}"
        script = step["run"].replace("${{ github.token }}", token).replace("${{ github.repository }}", "org/repo")
        script = script.replace("${{ github.sha }}", sha)
        script = script.replace("10.0.2.10:3000", f"127.0.0.1:{server.server_port}")
        destination, home = tmp_path / "checkout", tmp_path / "home"
        destination.mkdir()
        home.mkdir()
        env = dict(os.environ, HOME=str(home), CHECKOUT_TOKEN=token, GIT_TERMINAL_PROMPT="0")
        result = subprocess.run(["bash", "-e", "-c", script], cwd=destination, env=env, capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
        assert authorized and git("rev-parse", "HEAD", cwd=destination) == sha
        assert token not in (destination / ".git/config").read_text()
        assert token not in result.stderr
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
