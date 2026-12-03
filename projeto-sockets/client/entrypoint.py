"""Inicializador do Dashboard Streamlit compatível com execução local e GitHub Codespaces."""

from __future__ import annotations

import os
from collections.abc import Mapping


def _parse_optional_bool(raw: str) -> bool | None:
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    return None


def build_streamlit_args(env: Mapping[str, str] | None = None) -> list[str]:
    """Monta os argumentos CLI do Streamlit respeitando proxy HTTPS do Codespaces."""
    source = os.environ if env is None else env
    args = [
        "streamlit",
        "run",
        "app.py",
        "--server.port=8501",
        "--server.address=0.0.0.0",
        "--server.headless=true",
        "--browser.gatherUsageStats=false",
    ]

    is_codespaces = _parse_optional_bool(source.get("CODESPACES", "")) is True
    cors_override = _parse_optional_bool(source.get("DASHBOARD_ENABLE_CORS", ""))
    xsrf_override = _parse_optional_bool(source.get("DASHBOARD_ENABLE_XSRF_PROTECTION", ""))

    # No proxy reverso HTTPS do GitHub Codespaces (*.app.github.dev -> 127.0.0.1:8501),
    # o cabeçalho Origin difere de Host e bloqueia o WebSocket /_stcore/stream
    # caso CORS e XSRF permaneçam ativos.
    default_enabled = not is_codespaces
    enable_cors = default_enabled if cors_override is None else cors_override
    enable_xsrf = default_enabled if xsrf_override is None else xsrf_override

    if not enable_cors or not enable_xsrf:
        # No Streamlit, enableCORS=false requer enableXsrfProtection=false para ter efeito
        if not enable_cors:
            enable_xsrf = False
        args.append(f"--server.enableCORS={'true' if enable_cors else 'false'}")
        args.append(f"--server.enableXsrfProtection={'true' if enable_xsrf else 'false'}")

    return args


def main() -> None:
    args = build_streamlit_args()
    os.execvp(args[0], args)


if __name__ == "__main__":
    main()
