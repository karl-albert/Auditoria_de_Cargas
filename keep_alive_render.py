# -*- coding: utf-8 -*-
"""Rotina keep-alive para manter o serviço Auditoria_de_Cargas ativo no Render.

Uso:
  - Modo contínuo (a cada 10 minutos): python keep_alive_render.py
  - Execução única (cron / GitHub Actions / Agendador): python keep_alive_render.py --once
  - URL customizada: python keep_alive_render.py --url https://seu-servico.onrender.com
"""

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

BRT_TZ = timezone(timedelta(hours=-3))
DEFAULT_RENDER_URL = "https://auditoria-de-cargas.onrender.com"
DEFAULT_INTERVAL_SECONDS = 600  # 10 minutos


def agora_brt() -> str:
    return datetime.now(BRT_TZ).strftime("%Y-%m-%d %H:%M:%S")


def requisitar_url(url: str, timeout: int) -> tuple[int, str, float]:
    inicio = time.monotonic()
    req = urllib.request.Request(
        url,
        method="GET",
        headers={
            "User-Agent": "KeepAlive-AuditoriaDeCargas/1.0",
            "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        corpo = resp.read(512).decode("utf-8", errors="replace")
        ms = (time.monotonic() - inicio) * 1000.0
        return resp.status, corpo, ms


def ping_render(base_url: str, timeout: int = 75, max_tentativas: int = 3) -> bool:
    """Aciona /health (com fallback para /) tratando cold start do Render."""
    base = base_url.strip().rstrip("/")
    if not base.startswith(("http://", "https://")):
        base = "https://" + base

    endpoints = [f"{base}/health", f"{base}/"]

    for tentativa in range(1, max_tentativas + 1):
        for idx, target in enumerate(endpoints):
            try:
                status, corpo, ms = requisitar_url(target, timeout=timeout)
                detalhe = ""
                if target.endswith("/health"):
                    try:
                        payload = json.loads(corpo)
                        detalhe = f" | status={payload.get('status', 'ok')}"
                    except Exception:
                        pass
                print(
                    f"[{agora_brt()} BRT] OK ({status}) em {target} "
                    f"({ms:.0f} ms){detalhe}",
                    flush=True,
                )
                return True
            except urllib.error.HTTPError as e:
                if e.code == 404 and idx == 0:
                    # Serviço no Render ainda sem a rota /health -> tenta raiz /
                    continue
                print(
                    f"[{agora_brt()} BRT] Tentativa {tentativa}/{max_tentativas} "
                    f"falhou em {target}: HTTP {e.code}",
                    file=sys.stderr,
                    flush=True,
                )
                break
            except Exception as e:
                print(
                    f"[{agora_brt()} BRT] Tentativa {tentativa}/{max_tentativas} "
                    f"erro em {target}: {e}",
                    file=sys.stderr,
                    flush=True,
                )
                break

        if tentativa < max_tentativas:
            time.sleep(10)

    return False


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Keep-alive em Python para manter o Render acordado (10 em 10 min)."
    )
    parser.add_argument(
        "--url",
        default=os.environ.get("RENDER_URL", DEFAULT_RENDER_URL),
        help="URL pública .onrender.com do serviço (ou env RENDER_URL).",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=int(os.environ.get("KEEP_ALIVE_INTERVAL", DEFAULT_INTERVAL_SECONDS)),
        help="Intervalo em segundos entre pings no modo contínuo (padrão: 600 = 10 min).",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=75,
        help="Timeout em segundos por requisição (padrão: 75s para tolerar cold start).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Executa apenas 1 ping e encerra (ideal para GitHub Actions / Task Scheduler).",
    )
    args = parser.parse_args()

    if args.once:
        ok = ping_render(args.url, timeout=args.timeout)
        return 0 if ok else 1

    print(
        f"[{agora_brt()} BRT] Keep-alive iniciado para {args.url} "
        f"(a cada {args.interval}s). Ctrl+C para parar.",
        flush=True,
    )
    try:
        while True:
            ping_render(args.url, timeout=args.timeout)
            time.sleep(max(10, args.interval))
    except KeyboardInterrupt:
        print(f"\n[{agora_brt()} BRT] Keep-alive encerrado pelo usuário.", flush=True)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
