# -*- coding: utf-8 -*-
import os
import json
import socket
import uuid
import tempfile
import threading
from functools import wraps
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor
import requests
from flask import Flask, jsonify, request, render_template, session
from werkzeug.security import generate_password_hash, check_password_hash

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def load_env_file(env_path):
    """Carrega variáveis de um arquivo .env sem sobrescrever variáveis já definidas no ambiente."""
    if not os.path.exists(env_path):
        return
    with open(env_path, "r", encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip("'\"")
            if key:
                os.environ.setdefault(key, value)


load_env_file(os.path.join(BASE_DIR, ".env"))

CONFIG_PATH = os.path.join(BASE_DIR, "processos.json")
USERS_PATH = os.path.join(BASE_DIR, "usuarios.json")
HEALTH_STATE_PATH = os.path.join(tempfile.gettempdir(), "auditoria_cargas_health.json")
BRT_TZ = timezone(timedelta(hours=-3))
BOOT_TIME_BRT = datetime.now(BRT_TZ)
HEALTH_LOCK = threading.RLock()
HEALTH_STATS = {
    "total_pings": 0,
    "uptimerobot_pings": 0,
    "last_ping_iso": None,
    "last_uptimerobot_iso": None,
}

app = Flask(__name__, template_folder=os.path.join(BASE_DIR, "templates"))
app.secret_key = os.environ.get("SECRET_KEY", "monitor-karl-secret-2026")


def load_json(path, default):
    if not os.path.exists(path):
        return default
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_json(path, data):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def load_processos():
    return load_json(CONFIG_PATH, [])


def save_processos(data):
    save_json(CONFIG_PATH, data)


def load_usuarios():
    users = load_json(USERS_PATH, [])
    admin_env = os.environ.get("ADMIN_EMAIL", "").strip().lower()
    if admin_env and not any(u["email"].lower() == admin_env for u in users):
        users.append({"email": admin_env, "role": "admin", "password_hash": None})
        save_json(USERS_PATH, users)
    return users


def save_usuarios(data):
    save_json(USERS_PATH, data)


def login_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not session.get("user_email"):
            return jsonify({"error": "Não autenticado"}), 401
        return f(*args, **kwargs)
    return wrapper


def admin_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not session.get("user_email"):
            return jsonify({"error": "Não autenticado"}), 401
        if session.get("user_role") != "admin":
            return jsonify({"error": "Acesso restrito a administradores"}), 403
        return f(*args, **kwargs)
    return wrapper


def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def _github_headers(token=None):
    """Monta cabeçalhos para GitHub API usando GITHUB_TOKEN ou GH_PAT."""
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "Monitor-Web-Karl"}
    tok = (token if token is not None else (os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_PAT") or "")).strip()
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    return headers, tok


def check_github_actions(p, now):
    repo = p.get("repo", "").strip()
    workflow = p.get("workflow", "").strip()
    tol_h = float(p.get("tolerancia_horas", 24))
    if not repo:
        return {"status": "red", "ultima_atualizacao": "-", "detalhe": "Repositório não configurado"}

    url = (
        f"https://api.github.com/repos/{repo}/actions/workflows/{workflow}/runs?per_page=1"
        if workflow
        else f"https://api.github.com/repos/{repo}/actions/runs?per_page=1"
    )
    headers, token = _github_headers()

    r = requests.get(url, headers=headers, timeout=12)
    if r.status_code != 200:
        if r.status_code in (401, 403):
            detalhe = f"GitHub API HTTP {r.status_code} (token inválido ou sem permissão)"
        elif r.status_code == 404 and not token:
            detalhe = "GitHub API HTTP 404 (configure GITHUB_TOKEN)"
        elif r.status_code == 404:
            detalhe = "GitHub API HTTP 404 (repo/workflow não encontrado ou token sem acesso)"
        else:
            detalhe = f"GitHub API HTTP {r.status_code}"
        return {"status": "red", "ultima_atualizacao": "-", "detalhe": detalhe}

    runs = r.json().get("workflow_runs", [])
    if not runs:
        return {"status": "yellow", "ultima_atualizacao": "-", "detalhe": "Nenhuma execução encontrada"}

    run = runs[0]
    run_status = run.get("status")
    conclusion = run.get("conclusion")
    dt_str = run.get("updated_at") or run.get("created_at")
    dt_utc = datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
    dt_brt = dt_utc.astimezone(BRT_TZ)
    idade_h = (now - dt_brt).total_seconds() / 3600.0

    if run_status in ("in_progress", "queued"):
        return {"status": "yellow", "ultima_atualizacao": dt_brt.strftime("%d/%m %H:%M"), "detalhe": f"Em execução ({run_status})"}
    if conclusion != "success":
        return {"status": "red", "ultima_atualizacao": dt_brt.strftime("%d/%m %H:%M"), "detalhe": f"Falhou: {conclusion}"}
    if idade_h > tol_h:
        return {"status": "yellow", "ultima_atualizacao": dt_brt.strftime("%d/%m %H:%M"), "detalhe": f"Atrasado ({idade_h:.1f}h > {tol_h:.0f}h)"}
    return {"status": "green", "ultima_atualizacao": dt_brt.strftime("%d/%m %H:%M"), "detalhe": "Atualizado e em dia"}


def check_http_json(p, now):
    url = p.get("url", "").strip()
    campo_data = p.get("campo_data", "").strip()
    tol_h = float(p.get("tolerancia_horas", 24))
    if not url:
        return {"status": "red", "ultima_atualizacao": "-", "detalhe": "URL não configurada"}

    r = requests.get(url, headers={"User-Agent": "Monitor-Web-Karl", "Accept": "application/json"}, timeout=15)
    if r.status_code != 200:
        return {"status": "red", "ultima_atualizacao": "-", "detalhe": f"HTTP {r.status_code}"}

    try:
        data = r.json()
    except Exception:
        return {"status": "green", "ultima_atualizacao": now.strftime("%d/%m %H:%M"), "detalhe": "HTTP 200 OK"}

    if campo_data and campo_data in data:
        val = str(data[campo_data])[:10]
        try:
            dt = datetime.strptime(val, "%Y-%m-%d").replace(tzinfo=BRT_TZ)
            idade_h = (now - dt).total_seconds() / 3600.0
            if idade_h > tol_h:
                return {"status": "yellow", "ultima_atualizacao": val, "detalhe": f"Data defasada ({val})"}
            return {"status": "green", "ultima_atualizacao": val, "detalhe": "API OK e atualizada"}
        except Exception:
            return {"status": "green", "ultima_atualizacao": val, "detalhe": "API OK"}

    return {"status": "green", "ultima_atualizacao": now.strftime("%d/%m %H:%M"), "detalhe": "API respondeu 200 OK"}


def check_local_path(p, now):
    caminho = p.get("caminho", "").strip()
    ext = p.get("extensao", "").strip().lower()
    tol_h = float(p.get("tolerancia_horas", 24))
    if not caminho or not os.path.exists(caminho):
        return {"status": "red", "ultima_atualizacao": "-", "detalhe": "Caminho não encontrado (PC/Nuvem)"}

    if os.path.isfile(caminho):
        mtime = datetime.fromtimestamp(os.path.getmtime(caminho), tz=BRT_TZ)
        nome_arq = os.path.basename(caminho)
    else:
        arquivos = []
        for fn in os.listdir(caminho):
            fp = os.path.join(caminho, fn)
            if os.path.isfile(fp) and (not ext or fn.lower().endswith(ext)):
                arquivos.append((os.path.getmtime(fp), fn))
        if not arquivos:
            return {"status": "red", "ultima_atualizacao": "-", "detalhe": "Nenhum arquivo encontrado na pasta"}
        arquivos.sort(reverse=True)
        mtime = datetime.fromtimestamp(arquivos[0][0], tz=BRT_TZ)
        nome_arq = arquivos[0][1]

    idade_h = (now - mtime).total_seconds() / 3600.0
    if idade_h > tol_h:
        return {"status": "yellow", "ultima_atualizacao": mtime.strftime("%d/%m %H:%M"), "detalhe": f"Desatualizado ({nome_arq})"}
    return {"status": "green", "ultima_atualizacao": mtime.strftime("%d/%m %H:%M"), "detalhe": f"OK ({nome_arq})"}


def check_bigquery(p, now):
    tabela = p.get("tabela_bq", "").strip()
    col_data = p.get("coluna_data", "data").strip() or "data"
    key_path = p.get("key_path", "").strip()
    tol_h = float(p.get("tolerancia_horas", 24))
    if not tabela:
        return {"status": "red", "ultima_atualizacao": "-", "detalhe": "Tabela BQ não configurada"}

    try:
        from google.cloud import bigquery
        from google.oauth2 import service_account
        gcp_json = os.environ.get("GCP_SA_KEY")
        if gcp_json:
            creds = service_account.Credentials.from_service_account_info(json.loads(gcp_json))
        elif key_path and os.path.exists(key_path):
            creds = service_account.Credentials.from_service_account_file(key_path)
        else:
            creds = None
        client = bigquery.Client(credentials=creds) if creds else bigquery.Client()
        q = f"SELECT MAX({col_data}) AS max_dt, COUNT(*) AS total FROM `{tabela}`"
        row = list(client.query(q).result())[0]
        max_dt = row.max_dt
        if max_dt is None:
            return {"status": "red", "ultima_atualizacao": "-", "detalhe": "Tabela vazia"}
        dt = datetime(max_dt.year, max_dt.month, max_dt.day, tzinfo=BRT_TZ) if not isinstance(max_dt, datetime) else max_dt.replace(tzinfo=BRT_TZ)
        idade_h = (now - dt).total_seconds() / 3600.0
        if idade_h > tol_h:
            return {"status": "yellow", "ultima_atualizacao": dt.strftime("%d/%m/%Y"), "detalhe": f"{row.total:,} linhas (defasada)"}
        return {"status": "green", "ultima_atualizacao": dt.strftime("%d/%m/%Y"), "detalhe": f"{row.total:,} linhas"}
    except Exception as e:
        return {"status": "red", "ultima_atualizacao": "-", "detalhe": f"Erro BQ: {str(e)[:80]}"}


def check_uptimerobot(p, now):
    """Audita o Alive do Monitor de Cargas via UptimeRobot API (ou pings /health recebidos)."""
    tol_h = float(p.get("tolerancia_horas", 0.25))
    monitor_id = str(p.get("monitor_id", "")).strip()
    api_key = (os.environ.get("UPTIMEROBOT_API_KEY") or p.get("api_key") or "").strip()

    if api_key:
        payload = {
            "api_key": api_key,
            "format": "json",
            "response_times": "1",
            "response_times_limit": "1",
        }
        if monitor_id:
            payload["monitors"] = monitor_id

        r = requests.post(
            "https://api.uptimerobot.com/v2/getMonitors",
            data=payload,
            headers={"User-Agent": "Monitor-Web-Karl", "Cache-Control": "no-cache"},
            timeout=12,
        )
        if r.status_code != 200:
            return {"status": "red", "ultima_atualizacao": "-", "detalhe": f"UptimeRobot HTTP {r.status_code}"}

        body = r.json()
        if body.get("stat") != "ok":
            err_msg = (body.get("error") or {}).get("message", "Erro na API UptimeRobot")
            return {"status": "red", "ultima_atualizacao": "-", "detalhe": str(err_msg)[:90]}

        monitors = body.get("monitors") or []
        if not monitors:
            return {"status": "yellow", "ultima_atualizacao": "-", "detalhe": "Monitor não encontrado no UptimeRobot"}

        m = monitors[0]
        st = m.get("status")
        interval_min = max(1, int((m.get("interval") or 300) / 60))
        rts = m.get("response_times") or []
        dt_brt = None
        lat_ms = None
        if rts:
            if rts[0].get("datetime"):
                dt_brt = datetime.fromtimestamp(int(rts[0]["datetime"]), tz=timezone.utc).astimezone(BRT_TZ)
            lat_ms = rts[0].get("value")

        ultima = dt_brt.strftime("%d/%m %H:%M") if dt_brt else now.strftime("%d/%m %H:%M")
        if st == 2:
            if dt_brt and ((now - dt_brt).total_seconds() / 3600.0) > tol_h:
                atraso_min = (now - dt_brt).total_seconds() / 60.0
                return {"status": "yellow", "ultima_atualizacao": ultima, "detalhe": f"UptimeRobot sem check há {atraso_min:.0f} min"}
            lat_txt = f" · {lat_ms} ms" if lat_ms is not None else ""
            return {"status": "green", "ultima_atualizacao": ultima, "detalhe": f"UptimeRobot: Up ({interval_min} min{lat_txt})"}
        if st in (0, 1):
            msg = "UptimeRobot: Pausado" if st == 0 else "UptimeRobot: Aguardando 1º check"
            return {"status": "yellow", "ultima_atualizacao": ultima, "detalhe": msg}
        return {"status": "red", "ultima_atualizacao": ultima, "detalhe": f"UptimeRobot: Fora do ar (status {st})"}

    stats = _read_health_stats()
    last_ur_iso = stats.get("last_uptimerobot_iso")
    ur_count = int(stats.get("uptimerobot_pings", 0))
    if last_ur_iso:
        last_dt = datetime.fromisoformat(last_ur_iso)
        idade_h = (now - last_dt).total_seconds() / 3600.0
        idade_min = idade_h * 60.0
        ultima = last_dt.strftime("%d/%m %H:%M")
        if idade_h > tol_h:
            return {"status": "yellow", "ultima_atualizacao": ultima, "detalhe": f"Sem ping UptimeRobot há {idade_min:.0f} min"}
        return {"status": "green", "ultima_atualizacao": ultima, "detalhe": f"UptimeRobot ativo ({ur_count} pings · há {idade_min:.0f} min)"}

    return {"status": "yellow", "ultima_atualizacao": BOOT_TIME_BRT.strftime("%d/%m %H:%M"), "detalhe": "Aguardando ping UptimeRobot (ou UPTIMEROBOT_API_KEY)"}


def _read_health_stats():
    with HEALTH_LOCK:
        data = dict(HEALTH_STATS)
    try:
        if os.path.exists(HEALTH_STATE_PATH):
            disk = load_json(HEALTH_STATE_PATH, {})
            if (disk.get("last_uptimerobot_iso") or "") > (data.get("last_uptimerobot_iso") or ""):
                return disk
    except Exception:
        pass
    return data


def auditar_processo(p):
    now = datetime.now(BRT_TZ)
    tipo = p.get("tipo")
    try:
        if tipo == "github_actions":
            res = check_github_actions(p, now)
        elif tipo == "http_json":
            res = check_http_json(p, now)
        elif tipo == "local_path":
            res = check_local_path(p, now)
        elif tipo == "bigquery":
            res = check_bigquery(p, now)
        elif tipo == "uptimerobot":
            res = check_uptimerobot(p, now)
        else:
            res = {"status": "red", "ultima_atualizacao": "-", "detalhe": f"Tipo desconhecido: {tipo}"}
    except Exception as e:
        res = {"status": "red", "ultima_atualizacao": "-", "detalhe": str(e)[:100]}

    return {**p, **res}


@app.route("/")
def index():
    return render_template("index.html", local_ip=get_local_ip())


@app.route("/health", methods=["GET"])
def health():
    """Endpoint leve para healthcheck e keep-alive sem exigir autenticação."""
    now = datetime.now(BRT_TZ)
    ua = request.headers.get("User-Agent", "")
    is_uptime = "uptimerobot" in ua.lower()
    with HEALTH_LOCK:
        disk = _read_health_stats()
        if not HEALTH_STATS["last_uptimerobot_iso"] and disk.get("last_uptimerobot_iso"):
            HEALTH_STATS["last_uptimerobot_iso"] = disk["last_uptimerobot_iso"]
            HEALTH_STATS["uptimerobot_pings"] = max(HEALTH_STATS["uptimerobot_pings"], int(disk.get("uptimerobot_pings", 0)))
        HEALTH_STATS["total_pings"] += 1
        HEALTH_STATS["last_ping_iso"] = now.isoformat()
        if is_uptime:
            HEALTH_STATS["uptimerobot_pings"] += 1
            HEALTH_STATS["last_uptimerobot_iso"] = now.isoformat()
        snapshot = dict(HEALTH_STATS)
    try:
        save_json(HEALTH_STATE_PATH, snapshot)
    except Exception:
        pass

    last_ur = snapshot.get("last_uptimerobot_iso")
    return jsonify({
        "status": "ok",
        "service": "auditoria-de-cargas",
        "timestamp": now.strftime("%Y-%m-%d %H:%M:%S"),
        "uptimerobot_pings": snapshot["uptimerobot_pings"],
        "last_uptimerobot_ping": datetime.fromisoformat(last_ur).strftime("%d/%m %H:%M") if last_ur else None,
    }), 200


# --- Autenticação ---
@app.route("/api/auth/me", methods=["GET"])
def auth_me():
    if not session.get("user_email"):
        return jsonify({"authenticated": False})
    return jsonify({
        "authenticated": True,
        "email": session["user_email"],
        "role": session.get("user_role", "user"),
    })


@app.route("/api/auth/check", methods=["POST"])
def auth_check():
    email = (request.json or {}).get("email", "").strip().lower()
    users = load_usuarios()
    u = next((x for x in users if x["email"].lower() == email), None)
    if not u:
        return jsonify({"exists": False}), 404
    return jsonify({"exists": True, "first_access": u.get("password_hash") is None, "role": u.get("role", "user")})


@app.route("/api/auth/login", methods=["POST"])
def auth_login():
    data = request.json or {}
    email = data.get("email", "").strip().lower()
    password = data.get("password", "")
    if not email or not password:
        return jsonify({"error": "Informe e-mail e senha"}), 400

    users = load_usuarios()
    u = next((x for x in users if x["email"].lower() == email), None)
    if not u:
        return jsonify({"error": "E-mail não autorizado"}), 403

    if u.get("password_hash") is None:
        if len(password) < 4:
            return jsonify({"error": "A senha deve ter pelo menos 4 caracteres"}), 400
        u["password_hash"] = generate_password_hash(password)
        save_usuarios(users)
    else:
        if not check_password_hash(u["password_hash"], password):
            return jsonify({"error": "Senha incorreta"}), 401

    session["user_email"] = u["email"]
    session["user_role"] = u.get("role", "user")
    return jsonify({"authenticated": True, "email": u["email"], "role": session["user_role"]})


@app.route("/api/auth/logout", methods=["POST"])
def auth_logout():
    session.clear()
    return jsonify({"ok": True})


# --- Gestão de Usuários (Admin) ---
@app.route("/api/usuarios", methods=["GET"])
@admin_required
def api_get_usuarios():
    users = load_usuarios()
    return jsonify([{"email": u["email"], "role": u.get("role", "user"), "first_access": u.get("password_hash") is None} for u in users])


@app.route("/api/usuarios", methods=["POST"])
@admin_required
def api_add_usuario():
    data = request.json or {}
    email = data.get("email", "").strip().lower()
    role = data.get("role", "user")
    if role not in ("admin", "user"):
        role = "user"
    if not email or "@" not in email:
        return jsonify({"error": "E-mail inválido"}), 400

    users = load_usuarios()
    if any(u["email"].lower() == email for u in users):
        return jsonify({"error": "E-mail já cadastrado"}), 409

    users.append({"email": email, "role": role, "password_hash": None})
    save_usuarios(users)
    return jsonify({"email": email, "role": role, "first_access": True}), 201


@app.route("/api/usuarios/<path:email>", methods=["DELETE"])
@admin_required
def api_delete_usuario(email):
    email = email.strip().lower()
    if email == session.get("user_email", "").lower():
        return jsonify({"error": "Você não pode remover a si mesmo"}), 400
    users = [u for u in load_usuarios() if u["email"].lower() != email]
    save_usuarios(users)
    return jsonify({"ok": True})


# --- Auditoria e Processos ---
@app.route("/api/status", methods=["GET"])
@login_required
def api_status():
    processos = [p for p in load_processos() if p.get("ativo", True)]
    with ThreadPoolExecutor(max_workers=8) as ex:
        resultados = list(ex.map(auditar_processo, processos))
    return jsonify({
        "atualizado_em": datetime.now(BRT_TZ).strftime("%d/%m/%Y %H:%M:%S"),
        "itens": resultados,
    })


@app.route("/api/processos", methods=["GET"])
@login_required
def api_get_processos():
    return jsonify(load_processos())


@app.route("/api/processos", methods=["POST"])
@admin_required
def api_add_processo():
    novo = request.json or {}
    novo["id"] = novo.get("id") or str(uuid.uuid4())[:8]
    novo.setdefault("ativo", True)
    lista = load_processos()
    lista.append(novo)
    save_processos(lista)
    return jsonify(novo), 201


@app.route("/api/processos/<pid>", methods=["PUT"])
@admin_required
def api_update_processo(pid):
    dados = request.json or {}
    lista = load_processos()
    for i, item in enumerate(lista):
        if item.get("id") == pid:
            dados["id"] = pid
            lista[i] = dados
            save_processos(lista)
            return jsonify(dados)
    return jsonify({"error": "Não encontrado"}), 404


@app.route("/api/processos/<pid>", methods=["DELETE"])
@admin_required
def api_delete_processo(pid):
    lista = [p for p in load_processos() if p.get("id") != pid]
    save_processos(lista)
    return jsonify({"ok": True})


def trigger_github_actions(p):
    """Dispara manualmente um workflow_dispatch no GitHub Actions."""
    repo = p.get("repo", "").strip()
    workflow = p.get("workflow", "").strip()
    branch = p.get("branch", "").strip()
    if not repo:
        return False, "Repositório não configurado", 400

    headers, token = _github_headers()
    if not token:
        return False, "GITHUB_TOKEN/GH_PAT não configurado no ambiente", 400

    if not workflow:
        r_wf = requests.get(f"https://api.github.com/repos/{repo}/actions/workflows?per_page=10", headers=headers, timeout=12)
        if r_wf.status_code == 200:
            wfs = [w for w in r_wf.json().get("workflows", []) if w.get("state") == "active"]
            if wfs:
                workflow = str(wfs[0]["id"])
        if not workflow:
            return False, "Informe o nome do Workflow (.yml) em Editar antes de disparar", 400

    if not branch:
        r_repo = requests.get(f"https://api.github.com/repos/{repo}", headers=headers, timeout=10)
        branch = r_repo.json().get("default_branch", "main") if r_repo.status_code == 200 else "main"

    url = f"https://api.github.com/repos/{repo}/actions/workflows/{workflow}/dispatches"
    r = requests.post(url, headers=headers, json={"ref": branch}, timeout=12)
    if r.status_code in (200, 204):
        return True, f"Workflow '{workflow}' disparado em {repo} ({branch})!", 200
    if r.status_code in (401, 403):
        return False, f"GitHub HTTP {r.status_code}: token precisa de permissão Actions: Read and write (ou scope workflow/repo).", r.status_code
    if r.status_code == 404:
        return False, f"GitHub HTTP 404: repo/workflow '{workflow}' não encontrado ou token sem permissão.", 404
    if r.status_code == 422:
        return False, f"GitHub HTTP 422: confira se '{workflow}' tem 'workflow_dispatch:' habilitado na branch '{branch}'.", 422
    return False, f"GitHub HTTP {r.status_code}: {r.text[:140]}", r.status_code


def trigger_http_endpoint(p):
    """Aciona manualmente um endpoint HTTP configurado no processo."""
    trigger_url = (p.get("trigger_url") or p.get("url") or "").strip()
    method = (p.get("trigger_method") or "POST").strip().upper()
    if not trigger_url:
        return False, "URL não configurada", 400

    headers = {"User-Agent": "Monitor-Web-Karl", "Accept": "application/json"}
    if method == "GET":
        r = requests.get(trigger_url, headers=headers, timeout=25)
    else:
        r = requests.post(trigger_url, headers=headers, timeout=25)

    if 200 <= r.status_code < 300:
        return True, f"Rotina acionada via {method} ({r.status_code} OK)!", 200
    return False, f"Falha ao acionar ({method} HTTP {r.status_code})", r.status_code


@app.route("/api/processos/<pid>/executar", methods=["POST"])
@admin_required
def api_executar_processo(pid):
    lista = load_processos()
    proc = next((p for p in lista if p.get("id") == pid), None)
    if not proc:
        return jsonify({"error": "Processo não encontrado"}), 404

    tipo = proc.get("tipo")
    try:
        if tipo == "github_actions":
            ok, msg, code = trigger_github_actions(proc)
        elif tipo == "http_json":
            ok, msg, code = trigger_http_endpoint(proc)
        else:
            return jsonify({"error": "Execução manual disponível apenas para GitHub Actions e API/Render"}), 400
    except Exception as e:
        return jsonify({"error": f"Erro ao executar: {str(e)[:120]}"}), 500

    if not ok:
        return jsonify({"error": msg}), code
    return jsonify({"ok": True, "message": msg})


if __name__ == "__main__":
    ip = get_local_ip()
    port = int(os.environ.get("PORT", 5050))
    print(f"\nMonitor Web rodando!\n -> No PC:     http://localhost:{port}\n -> No iPhone: http://{ip}:{port}\n")
    app.run(host="0.0.0.0", port=port, debug=False)
