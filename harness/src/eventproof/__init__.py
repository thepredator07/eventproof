import os
from pathlib import Path

# API keys live in a git-ignored harness/.env (KEY=value per line); real env vars win.
_env_file = Path(__file__).resolve().parents[2] / ".env"
if _env_file.exists():
    for _line in _env_file.read_text(encoding="utf-8").splitlines():
        if "=" in _line and not _line.lstrip().startswith("#"):
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip())

# Some antivirus products (e.g. Avast HTTPS scanning) set SSLKEYLOGFILE to a named pipe.
# Python's ssl module then asks OpenSSL to open it, which aborts the process on Windows
# ("OPENSSL_Uplink ... no OPENSSL_Applink"). The harness never needs TLS key logging.
os.environ.pop("SSLKEYLOGFILE", None)

# Verify HTTPS against the OS trust store, so machines with TLS-inspecting antivirus or
# corporate proxies can reach model APIs without extra certificate setup.
import truststore  # noqa: E402

truststore.inject_into_ssl()
