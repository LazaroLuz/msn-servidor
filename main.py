"""
MSN Recriado - servidor (FastAPI + WebSocket + SQLite local / Postgres no Render)

Rodar:
    uv run uvicorn main:app --host 0.0.0.0 --port 8765

API:
    POST /cadastro  {usuario, senha, nome}            -> {token, usuario, nome}
    POST /login     {usuario, senha}                  -> {token, usuario, nome}
    GET  /contatos  (Authorization: Bearer <token>)   -> [{usuario, nome, status, frase, foto_base64}]
    POST /perfil    (Bearer) {nome, frase, status, foto_base64}
    GET  /mensagens/{usuario} (Bearer)                -> [{de, para, texto, quando}]
    WS   /ws?token=<token>
         cliente  -> {tipo: "mensagem", para, texto}
                     {tipo: "atencao", para}
                     {tipo: "status", status}
         servidor -> {tipo: "mensagem", de, texto, quando}
                     {tipo: "atencao", de}
                     {tipo: "status", usuario, status, frase}

Status possíveis: online, ocupado, ausente, offline.
Ao conectar no WebSocket o usuário fica "online"; ao desconectar
(sem nenhuma outra conexão aberta), fica "offline".
"""

import hashlib
import hmac
import os
import secrets
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

STATUS_VALIDOS = {"online", "ocupado", "ausente", "offline", "invisivel"}

app = FastAPI(title="MSN Recriado - servidor")

# Rede local / desenvolvimento: libera qualquer origem.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------- banco
# Local (PC dele): SQLite em msn.db, como sempre.
# Render (teste online): se existir DATABASE_URL de Postgres, usa Postgres.
# Isso importa porque o disco do plano gratis do Render e temporario:
# um SQLite la sumiria (contas e historico) quando o servico dormisse.

def _url_postgres() -> str | None:
    url = os.environ.get("DATABASE_URL", "").strip()
    if url.startswith(("postgres://", "postgresql://")):
        return url
    return None


def caminho_banco() -> str:
    """Arquivo SQLite local (ao lado deste main.py). MSN_DB sobrescreve (testes)."""
    return os.environ.get("MSN_DB") or str(Path(__file__).with_name("msn.db"))


_bancos_inicializados: set[str] = set()

_TABELAS_COMUNS = [
    """
    CREATE TABLE IF NOT EXISTS usuarios (
        usuario     TEXT PRIMARY KEY,
        senha_hash  TEXT NOT NULL,
        nome        TEXT NOT NULL,
        frase       TEXT NOT NULL DEFAULT '',
        status      TEXT NOT NULL DEFAULT 'offline',
        foto_base64 TEXT NOT NULL DEFAULT ''
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS tokens (
        token   TEXT PRIMARY KEY,
        usuario TEXT NOT NULL
    )
    """,
]


def _inicializar_banco(chave: str) -> None:
    """Cria as tabelas uma unica vez por banco (SQLite local ou Postgres)."""
    if chave in _bancos_inicializados:
        return
    url = _url_postgres()
    if url:
        import psycopg

        with psycopg.connect(url) as conexao:
            with conexao.cursor() as cursor:
                for comando in _TABELAS_COMUNS:
                    cursor.execute(comando)
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS mensagens (
                        id     SERIAL PRIMARY KEY,
                        de     TEXT NOT NULL,
                        para   TEXT NOT NULL,
                        texto  TEXT NOT NULL,
                        quando TEXT NOT NULL
                    )
                    """
                )
    else:
        conexao = sqlite3.connect(chave)
        try:
            for comando in _TABELAS_COMUNS:
                conexao.execute(comando)
            conexao.execute(
                """
                CREATE TABLE IF NOT EXISTS mensagens (
                    id     INTEGER PRIMARY KEY AUTOINCREMENT,
                    de     TEXT NOT NULL,
                    para   TEXT NOT NULL,
                    texto  TEXT NOT NULL,
                    quando TEXT NOT NULL
                )
                """
            )
            conexao.commit()
        finally:
            conexao.close()
    _bancos_inicializados.add(chave)


class _Resultado:
    """fetchone/fetchall devolvendo dict nos dois bancos."""

    def __init__(self, cursor, postgres: bool):
        self._cursor = cursor
        self._postgres = postgres

    def _como_dict(self, linha):
        if linha is None:
            return None
        if self._postgres:
            colunas = [descricao.name for descricao in self._cursor.description]
            return dict(zip(colunas, linha))
        return dict(linha)

    def fetchone(self):
        return self._como_dict(self._cursor.fetchone())

    def fetchall(self):
        return [self._como_dict(linha) for linha in self._cursor.fetchall()]


class _ConexaoBanco:
    """Mesma cara para SQLite e Postgres: execute com '?' nos dois."""

    def __init__(self, conexao, postgres: bool):
        self._conexao = conexao
        self._postgres = postgres

    def execute(self, sql: str, parametros=()):
        # LOWER() funciona nos dois; COLLATE NOCASE so existe no SQLite.
        sql = sql.replace(
            "ORDER BY nome COLLATE NOCASE, usuario",
            "ORDER BY LOWER(nome), usuario",
        )
        if self._postgres:
            cursor = self._conexao.cursor()
            cursor.execute(sql.replace("?", "%s"), parametros)
            return _Resultado(cursor, postgres=True)
        return _Resultado(self._conexao.execute(sql, parametros), postgres=False)


@contextmanager
def conectar():
    """Uso: `with conectar() as db: ...` - commita no fim e sempre fecha."""
    url = _url_postgres()
    if url:
        import psycopg

        _inicializar_banco("postgres")
        conexao = psycopg.connect(url)
        try:
            yield _ConexaoBanco(conexao, postgres=True)
            conexao.commit()
        except Exception:
            conexao.rollback()
            raise
        finally:
            conexao.close()
        return

    caminho = caminho_banco()
    _inicializar_banco(caminho)
    conexao = sqlite3.connect(caminho, timeout=10)
    conexao.row_factory = sqlite3.Row
    try:
        yield _ConexaoBanco(conexao, postgres=False)
        conexao.commit()
    except Exception:
        conexao.rollback()
        raise
    finally:
        conexao.close()


# ---------------------------------------------------------------- senha / token

def gerar_hash_senha(senha: str) -> str:
    salt = secrets.token_bytes(16)
    derivado = hashlib.pbkdf2_hmac("sha256", senha.encode("utf-8"), salt, 200_000)
    return f"{salt.hex()}${derivado.hex()}"


def conferir_senha(senha: str, guardado: str) -> bool:
    try:
        salt_hex, hash_hex = guardado.split("$", 1)
        derivado = hashlib.pbkdf2_hmac(
            "sha256", senha.encode("utf-8"), bytes.fromhex(salt_hex), 200_000
        )
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(derivado.hex(), hash_hex)


def novo_token(usuario: str) -> str:
    token = secrets.token_urlsafe(32)
    with conectar() as db:
        db.execute("INSERT INTO tokens (token, usuario) VALUES (?, ?)", (token, usuario))
    return token


def usuario_do_token(token: str | None) -> str | None:
    if not token:
        return None
    with conectar() as db:
        linha = db.execute(
            "SELECT usuario FROM tokens WHERE token = ?", (token,)
        ).fetchone()
    return linha["usuario"] if linha else None


def exigir_usuario(authorization: str | None = Header(default=None)) -> str:
    """Dependência: exige 'Authorization: Bearer <token>' válido."""
    token = None
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization[7:].strip()
    usuario = usuario_do_token(token)
    if not usuario:
        raise HTTPException(status_code=401, detail="token inválido ou ausente")
    return usuario


def normalizar_usuario(usuario: str) -> str:
    return usuario.strip().lower()


def agora_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------- modelos

class Cadastro(BaseModel):
    usuario: str
    senha: str
    nome: str


class Login(BaseModel):
    usuario: str
    senha: str


class Perfil(BaseModel):
    nome: str | None = None
    frase: str | None = None
    status: str | None = None
    foto_base64: str | None = None


# ---------------------------------------------------------------- conexões WS

# usuario -> conjunto de WebSockets abertos (pode abrir no PC e no celular)
conexoes: dict[str, set[WebSocket]] = {}


async def enviar_para(usuario: str, pacote: dict) -> None:
    for ws in list(conexoes.get(usuario, ())):
        try:
            await ws.send_json(pacote)
        except Exception:
            conexoes.get(usuario, set()).discard(ws)


async def avisar_status(usuario: str) -> None:
    """Avisa todos os outros conectados que o status/frase mudou."""
    with conectar() as db:
        linha = db.execute(
            "SELECT nome, status, frase, foto_base64 FROM usuarios WHERE usuario = ?", (usuario,)
        ).fetchone()
    if not linha:
        return
    pacote = {
        "tipo": "status",
        "usuario": usuario,
        "nome": linha["nome"],
        "status": linha["status"],
        "frase": linha["frase"],
        "foto_base64": linha["foto_base64"],
    }
    for outro in list(conexoes):
        if outro != usuario:
            await enviar_para(outro, pacote)


def definir_status(usuario: str, status: str) -> None:
    with conectar() as db:
        db.execute(
            "UPDATE usuarios SET status = ? WHERE usuario = ?", (status, usuario)
        )


# ---------------------------------------------------------------- rotas HTTP

@app.get("/")
@app.get("/healthz")
def raiz():
    return {"ok": True, "servico": "msn-servidor"}


@app.post("/cadastro")
def cadastro(dados: Cadastro):
    usuario = normalizar_usuario(dados.usuario)
    nome = dados.nome.strip()
    if not usuario or not dados.senha or not nome:
        raise HTTPException(status_code=400, detail="usuario, senha e nome são obrigatórios")
    with conectar() as db:
        existe = db.execute(
            "SELECT usuario FROM usuarios WHERE usuario = ?", (usuario,)
        ).fetchone()
        if existe:
            raise HTTPException(status_code=409, detail="usuário já existe")
        db.execute(
            "INSERT INTO usuarios (usuario, senha_hash, nome) VALUES (?, ?, ?)",
            (usuario, gerar_hash_senha(dados.senha), nome),
        )
    return {"token": novo_token(usuario), "usuario": usuario, "nome": nome}


@app.post("/login")
def login(dados: Login):
    usuario = normalizar_usuario(dados.usuario)
    with conectar() as db:
        linha = db.execute(
            "SELECT senha_hash, nome FROM usuarios WHERE usuario = ?", (usuario,)
        ).fetchone()
    if not linha or not conferir_senha(dados.senha, linha["senha_hash"]):
        raise HTTPException(status_code=401, detail="usuário ou senha incorretos")
    return {"token": novo_token(usuario), "usuario": usuario, "nome": linha["nome"]}


@app.get("/contatos")
def contatos(eu: str = Depends(exigir_usuario)):
    with conectar() as db:
        linhas = db.execute(
            """
            SELECT usuario, nome, status, frase, foto_base64
            FROM usuarios
            WHERE usuario != ?
            ORDER BY nome COLLATE NOCASE, usuario
            """,
            (eu,),
        ).fetchall()
    return [dict(linha) for linha in linhas]


@app.post("/perfil")
async def perfil(dados: Perfil, eu: str = Depends(exigir_usuario)):
    enviados = dados.model_fields_set
    if "status" in enviados and dados.status not in STATUS_VALIDOS:
        raise HTTPException(
            status_code=400,
            detail=f"status inválido; use um de: {', '.join(sorted(STATUS_VALIDOS))}",
        )
    with conectar() as db:
        atual = db.execute(
            "SELECT nome, frase, status, foto_base64 FROM usuarios WHERE usuario = ?",
            (eu,),
        ).fetchone()
        novo = {
            "nome": dados.nome if "nome" in enviados and dados.nome else atual["nome"],
            "frase": dados.frase if "frase" in enviados and dados.frase is not None else atual["frase"],
            "status": dados.status if "status" in enviados and dados.status else atual["status"],
            "foto_base64": (
                dados.foto_base64
                if "foto_base64" in enviados and dados.foto_base64 is not None
                else atual["foto_base64"]
            ),
        }
        db.execute(
            """
            UPDATE usuarios SET nome = ?, frase = ?, status = ?, foto_base64 = ?
            WHERE usuario = ?
            """,
            (novo["nome"], novo["frase"], novo["status"], novo["foto_base64"], eu),
        )
    await avisar_status(eu)
    return {"usuario": eu, **novo}


@app.get("/mensagens/{usuario}")
def mensagens(usuario: str, eu: str = Depends(exigir_usuario)):
    outro = normalizar_usuario(usuario)
    with conectar() as db:
        linhas = db.execute(
            """
            SELECT de, para, texto, quando FROM mensagens
            WHERE (de = ? AND para = ?) OR (de = ? AND para = ?)
            ORDER BY id ASC
            """,
            (eu, outro, outro, eu),
        ).fetchall()
    return [dict(linha) for linha in linhas]


# ---------------------------------------------------------------- WebSocket

@app.websocket("/ws")
async def websocket(websocket: WebSocket):
    usuario = usuario_do_token(websocket.query_params.get("token"))
    if not usuario:
        await websocket.close(code=4401)
        return

    await websocket.accept()
    conexoes.setdefault(usuario, set()).add(websocket)
    definir_status(usuario, "online")
    await avisar_status(usuario)

    try:
        while True:
            pacote = await websocket.receive_json()
            tipo = pacote.get("tipo")

            if tipo == "mensagem":
                para = normalizar_usuario(str(pacote.get("para") or ""))
                texto = str(pacote.get("texto") or "")
                if not para or not texto:
                    continue
                quando = agora_iso()
                with conectar() as db:
                    db.execute(
                        "INSERT INTO mensagens (de, para, texto, quando) VALUES (?, ?, ?, ?)",
                        (usuario, para, texto, quando),
                    )
                await enviar_para(
                    para,
                    {"tipo": "mensagem", "de": usuario, "texto": texto, "quando": quando},
                )

            elif tipo == "atencao":
                para = normalizar_usuario(str(pacote.get("para") or ""))
                if para:
                    await enviar_para(para, {"tipo": "atencao", "de": usuario})

            elif tipo == "status":
                status = pacote.get("status")
                if status in STATUS_VALIDOS:
                    definir_status(usuario, status)
                    await avisar_status(usuario)
            # tipos desconhecidos são ignorados
    except WebSocketDisconnect:
        pass
    finally:
        conexoes.get(usuario, set()).discard(websocket)
        if not conexoes.get(usuario):
            conexoes.pop(usuario, None)
            definir_status(usuario, "offline")
            await avisar_status(usuario)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8765")))
