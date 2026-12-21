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
    GET  /chamada   página da chamada de vídeo (WebRTC). Os dados da
                    chamada vão no fragmento da URL (#token=...&para=...
                    &nome=...&papel=chamando|recebendo&chamada_id=...),
                    que o navegador não envia ao servidor HTTP.
    WS   /ws?token=<token>
         cliente  -> {tipo: "mensagem", para, texto}
                     {tipo: "atencao", para}
                     {tipo: "status", status}
                     {tipo: "chamada_convite"|"chamada_aceita"|
                            "chamada_recusada"|"chamada_oferta"|
                            "chamada_resposta"|"chamada_ice"|
                            "chamada_encerrada", para, chamada_id, dados?}
         servidor -> {tipo: "mensagem", de, texto, quando}
                     {tipo: "atencao", de}
                     {tipo: "status", usuario, status, frase}
                     {tipo: "chamada_*", de, para, chamada_id, dados?}
                     {tipo: "chamada_indisponivel", para, chamada_id}

Sinalização de chamada: o servidor só relaya o pacote para as conexões
de "para" (menos a conexão de origem, para a mesma conta em dois
aparelhos funcionar), injetando de=<usuário autenticado>. Se "para"
não tiver nenhuma outra conexão, quem enviou recebe
"chamada_indisponivel". Nada da sinalização é gravado no banco.

Status possíveis: online, ocupado, ausente, offline, invisivel.
Ao conectar no WebSocket o usuário fica "online" (se estava offline;
ocupado/ausente/invisivel sao mantidos ate o cliente reafirmar).
Ao desconectar a ultima conexao, espera uma folga
(MSN_FOLGA_OFFLINE_SEGUNDOS, padrao 60s) antes de marcar "offline":
minimizar o app, trocar de rede ou reconectar nao pisca o status.
Status "offline" enviado de proposito vale na hora.
Presença é a conexão viva: status salvo "offline" com WebSocket
aberto conta como online, e sem conexão (fora da folga) conta como
offline, no /contatos e nos avisos. Ao (re)conectar, no ping e no
pedido {tipo: "presenca"}, o servidor manda a presença atual de
todos para aquela conexão, pra lista nunca ficar com status velho.
"""

import asyncio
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
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

STATUS_VALIDOS = {"online", "ocupado", "ausente", "offline", "invisivel"}

# Tipos de sinalização da chamada de vídeo relayados pelo WebSocket.
# "chamada_indisponivel" é só servidor -> cliente, nunca relayado.
TIPOS_CHAMADA = frozenset(
    {
        "chamada_convite",
        "chamada_aceita",
        "chamada_recusada",
        "chamada_oferta",
        "chamada_resposta",
        "chamada_ice",
        "chamada_encerrada",
    }
)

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

# Folga antes de marcar offline quando a ultima conexao cai.
FOLGA_OFFLINE_SEGUNDOS = float(
    os.environ.get("MSN_FOLGA_OFFLINE_SEGUNDOS", "60")
)
# usuario -> tarefa aguardando a folga (cancelada se reconectar)
_tarefas_offline: dict[str, asyncio.Task] = {}


async def enviar_para(
    usuario: str, pacote: dict, excluir: WebSocket | None = None
) -> int:
    """Envia para todas as conexões do usuário; devolve quantas receberam.

    `excluir` pula uma conexão específica (a de origem, na sinalização
    de chamada: a mesma conta pode estar aberta em dois aparelhos e o
    pacote não pode voltar para quem enviou).
    """
    entregues = 0
    for ws in list(conexoes.get(usuario, ())):
        if ws is excluir:
            continue
        try:
            await ws.send_json(pacote)
            entregues += 1
        except Exception:
            conexoes.get(usuario, set()).discard(ws)
    return entregues


def status_efetivo(usuario: str, status_salvo: str) -> str:
    """Presença de verdade: conexão viva manda, não o status salvo.

    O status salvo podia ficar "offline" (outro aparelho da mesma
    conta saiu, serviço antigo avisou offline, perfil salvou offline)
    mesmo com o WebSocket aberto e trocando mensagem — aí um lado
    via online e o outro offline. Com conexão aberta, offline salvo
    vira online; sem conexão (e fora da folga de reconexão), qualquer
    status salvo vira offline. Ausente/ocupado/invisível com conexão
    continuam como a pessoa escolheu.
    """
    if conexoes.get(usuario):
        return "online" if status_salvo == "offline" else status_salvo
    if usuario in _tarefas_offline:
        return status_salvo  # folga: reconectar não pisca offline
    return "offline"


async def avisar_status(usuario: str, forcado: str | None = None) -> None:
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
        "status": forcado or status_efetivo(usuario, linha["status"]),
        "frase": linha["frase"],
        "foto_base64": linha["foto_base64"],
    }
    for outro in list(conexoes):
        if outro != usuario:
            await enviar_para(outro, pacote)


async def enviar_presenca_para(websocket: WebSocket, eu: str) -> None:
    """Foto atual da presença de todos, só para quem (re)conectou.

    Sem isto, quem entra depois só sabe o status dos outros pelo
    /contatos daquele instante; se perdeu um aviso (app minimizado,
    rede trocou), ficava com offline velho na tela. Pacote leve,
    sem foto (cliente mantém a que já tem).
    """
    with conectar() as db:
        linhas = db.execute(
            "SELECT usuario, nome, status, frase FROM usuarios WHERE usuario != ?",
            (eu,),
        ).fetchall()
    for linha in linhas:
        try:
            await websocket.send_json(
                {
                    "tipo": "status",
                    "usuario": linha["usuario"],
                    "nome": linha["nome"],
                    "status": status_efetivo(linha["usuario"], linha["status"]),
                    "frase": linha["frase"],
                }
            )
        except Exception:
            return


def definir_status(usuario: str, status: str) -> None:
    with conectar() as db:
        db.execute(
            "UPDATE usuarios SET status = ? WHERE usuario = ?", (status, usuario)
        )


def status_atual(usuario: str) -> str:
    with conectar() as db:
        linha = db.execute(
            "SELECT status FROM usuarios WHERE usuario = ?", (usuario,)
        ).fetchone()
    return linha["status"] if linha else "offline"


async def _offline_depois_da_folga(usuario: str) -> None:
    try:
        await asyncio.sleep(FOLGA_OFFLINE_SEGUNDOS)
    except asyncio.CancelledError:
        return
    _tarefas_offline.pop(usuario, None)
    if conexoes.get(usuario):
        return  # reconectou nesse meio tempo
    if status_atual(usuario) != "offline":
        definir_status(usuario, "offline")
        await avisar_status(usuario)


def agendar_offline(usuario: str) -> None:
    cancelar_offline(usuario)
    if FOLGA_OFFLINE_SEGUNDOS <= 0:
        definir_status(usuario, "offline")
        asyncio.get_running_loop().create_task(avisar_status(usuario))
        return
    _tarefas_offline[usuario] = asyncio.get_running_loop().create_task(
        _offline_depois_da_folga(usuario)
    )


def cancelar_offline(usuario: str) -> None:
    tarefa = _tarefas_offline.pop(usuario, None)
    if tarefa is not None:
        tarefa.cancel()


# ---------------------------------------------------------------- página da chamada
# Página única (HTML/CSS/JS) servida em GET /chamada. Token, contato,
# nome, papel e chamada_id vêm do fragmento (#...) da URL: o fragmento
# não é enviado ao servidor HTTP, e o JS o apaga da barra de endereço
# logo depois de ler. O nome do contato só entra na tela via
# textContent (nunca innerHTML), então nome com <script> vira texto.

PAGINA_CHAMADA_HTML = """<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>Chamada de vídeo — MSN Recriado</title>
<style>
  * { box-sizing: border-box; }
  html, body { height: 100%; }
  body {
    margin: 0; overflow: hidden; color: #fff;
    font-family: "Segoe UI", Tahoma, Verdana, Arial, sans-serif;
    background: #041c40;
  }
  #palco {
    position: relative; height: 100dvh;
    background:
      radial-gradient(ellipse at 50% 30%, rgba(94, 178, 236, .45), rgba(94, 178, 236, 0) 60%),
      linear-gradient(160deg, #0b5fa5 0%, #062a5e 60%, #041c40 100%);
  }
  #videoRemoto {
    position: absolute; inset: 0; width: 100%; height: 100%;
    object-fit: cover; background: #041c40;
  }
  #espera {
    position: absolute; inset: 0; pointer-events: none;
    display: flex; flex-direction: column; align-items: center; justify-content: center;
    gap: 14px; text-align: center; padding: 96px 20px 120px;
  }
  #espera.oculto { display: none; }
  #avatar {
    width: 110px; height: 110px; border-radius: 50%;
    display: flex; align-items: center; justify-content: center;
    font-size: 52px; font-weight: 600;
    background: linear-gradient(145deg, #7ec8f7, #1668b4);
    border: 3px solid rgba(255, 255, 255, .75);
    box-shadow: 0 10px 30px rgba(0, 0, 0, .35);
  }
  #nomeEspera {
    font-size: 28px; font-weight: 600; overflow-wrap: anywhere;
    text-shadow: 0 2px 8px rgba(0, 0, 0, .5);
  }
  header {
    position: absolute; top: 0; left: 0; right: 0;
    display: flex; align-items: center; gap: 12px; padding: 12px 18px;
    background: linear-gradient(180deg, #2f8fd6, #0b5fa5);
    box-shadow: 0 2px 12px rgba(0, 0, 0, .35);
  }
  header .logo { width: 36px; height: 36px; flex: none; }
  header h1 { font-size: 20px; margin: 0; overflow-wrap: anywhere; }
  header p { font-size: 14px; margin: 2px 0 0; opacity: .94; }
  #videoLocal {
    position: absolute; right: 16px; bottom: 98px;
    width: min(28vw, 220px); aspect-ratio: 4 / 3; object-fit: cover;
    border-radius: 14px; border: 2px solid rgba(255, 255, 255, .85);
    background: #0a3d73; transform: scaleX(-1);
    box-shadow: 0 8px 24px rgba(0, 0, 0, .45);
  }
  #controles {
    position: absolute; left: 0; right: 0; bottom: 0;
    display: flex; flex-wrap: wrap; gap: 10px; justify-content: center;
    padding: 18px 14px calc(18px + env(safe-area-inset-bottom));
    background: linear-gradient(0deg, rgba(4, 28, 64, .92), rgba(4, 28, 64, 0));
  }
  button {
    font: inherit; font-weight: 600; cursor: pointer;
    color: #073763; background: linear-gradient(180deg, #ffffff, #cfeaff);
    border: 1px solid #8fc7ef; border-radius: 999px; padding: 11px 18px;
  }
  button:hover:not(:disabled) { filter: brightness(1.06); }
  button:disabled { opacity: .45; cursor: default; }
  button[aria-pressed="true"] {
    background: linear-gradient(180deg, #ffe9a8, #ffc94d); color: #5c4300;
    border-color: #e0aa2e;
  }
  button.encerrar {
    background: linear-gradient(180deg, #ff7a6b, #d92c1e);
    border-color: #ffb3a8; color: #fff;
  }
  @media (max-width: 600px) {
    #avatar { width: 88px; height: 88px; font-size: 42px; }
    #nomeEspera { font-size: 22px; }
    #videoLocal { width: 34vw; bottom: 116px; }
    button { padding: 10px 14px; }
  }
</style>
</head>
<body>
<main id="palco">
  <video id="videoRemoto" autoplay playsinline></video>

  <div id="espera">
    <div id="avatar" aria-hidden="true">?</div>
    <div id="nomeEspera"></div>
  </div>

  <header>
    <svg class="logo" viewBox="0 0 48 48" aria-hidden="true">
      <ellipse cx="15" cy="17" rx="11" ry="8" fill="#bfe6ff" transform="rotate(-30 15 17)"/>
      <ellipse cx="33" cy="17" rx="11" ry="8" fill="#ffffff" transform="rotate(30 33 17)"/>
      <ellipse cx="16" cy="33" rx="9" ry="7" fill="#5db2ec" transform="rotate(25 16 33)"/>
      <ellipse cx="32" cy="33" rx="9" ry="7" fill="#8fd0f7" transform="rotate(-25 32 33)"/>
      <rect x="22.5" y="12" width="3" height="26" rx="1.5" fill="#073763"/>
    </svg>
    <div>
      <h1 id="nome">Chamada de vídeo</h1>
      <p id="status" aria-live="polite">Preparando…</p>
    </div>
  </header>

  <video id="videoLocal" autoplay playsinline muted></video>

  <nav id="controles">
    <button type="button" id="btnMic" disabled aria-pressed="false">Mutar microfone</button>
    <button type="button" id="btnCamera" disabled aria-pressed="false">Desligar câmera</button>
    <button type="button" id="btnEncerrar" class="encerrar" disabled>Encerrar</button>
  </nav>
</main>
<noscript><p style="padding:20px">Esta página precisa de JavaScript para a chamada de vídeo.</p></noscript>

<script>
'use strict';

// ---- parâmetros do fragmento (#token=...&para=...&nome=...&papel=...&chamada_id=...)
var params = new URLSearchParams(location.hash.replace(/^#/, ''));
var token = params.get('token') || '';
var para = (params.get('para') || '').trim().toLowerCase();
var nome = (params.get('nome') || '').trim() || para || 'Contato';
var papel = params.get('papel') || '';
var chamadaId = (params.get('chamada_id') || '').trim();

// Tira o fragmento (com o token) da barra de endereço/histórico.
try { history.replaceState(null, '', location.pathname); } catch (e) { /* sem problema */ }

function $(id) { return document.getElementById(id); }

// Nome sempre via textContent: nome com HTML/script aparece como texto.
document.title = 'Chamada com ' + nome + ' — MSN Recriado';
$('nome').textContent = nome;
$('nomeEspera').textContent = nome;
$('avatar').textContent = (nome.charAt(0) || '?').toUpperCase();

var ws = null;
var pc = null;
var fluxoLocal = null;
var finalizado = false;
var midiaPronta = false;
var wsPronto = false;
var inicioEnviado = false;   // convite (chamando) ou aceita (recebendo) já enviado
var ofertaEnviada = false;
var respostaEnviada = false;
var remotoConectado = false;
var erroFatal = null;        // erro de mídia aguardando o WS para avisar o outro lado
var temporizador = null;
var candidatosPendentes = [];

function definirStatus(texto) { $('status').textContent = texto; }

function enviar(tipo, dados) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  var pacote = { tipo: tipo, para: para, chamada_id: chamadaId };
  if (dados !== undefined) pacote.dados = dados;
  ws.send(JSON.stringify(pacote));
  return true;
}

function fecharMidia() {
  if (fluxoLocal) {
    fluxoLocal.getTracks().forEach(function (trilha) { trilha.stop(); });
    fluxoLocal = null;
  }
  $('videoLocal').srcObject = null;
  $('videoRemoto').srcObject = null;
}

// Encerra tudo por aqui: mostra o aviso, fecha mídia/peer e (se pedido)
// avisa o outro lado antes de fechar o WebSocket.
function finalizar(mensagem, opcoes) {
  if (finalizado) return;
  finalizado = true;
  opcoes = opcoes || {};
  if (temporizador) { clearTimeout(temporizador); temporizador = null; }
  definirStatus(mensagem);
  $('espera').classList.remove('oculto');
  $('btnMic').disabled = true;
  $('btnCamera').disabled = true;
  $('btnEncerrar').disabled = true;
  fecharMidia();
  if (pc) { try { pc.close(); } catch (e) { /* já fechado */ } pc = null; }
  if (ws && ws.readyState === WebSocket.OPEN) {
    var avisou = opcoes.avisar ? enviar(opcoes.avisar, opcoes.dadosAviso) : false;
    var socket = ws;
    // Dá um instante para o aviso sair antes de fechar o socket.
    setTimeout(function () { try { socket.close(); } catch (e) { /* já fechado */ } },
               avisou ? 300 : 0);
  }
}

// 45s sem conectar (convite sem resposta ou negociação travada) encerra.
function armarTimeout(mensagem) {
  if (temporizador) clearTimeout(temporizador);
  temporizador = setTimeout(function () {
    if (!remotoConectado) finalizar(mensagem, { avisar: 'chamada_encerrada' });
  }, 45000);
}

function gerarChamadaId() {
  if (window.crypto && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID();
  }
  return 'chamada-' + Date.now().toString(36) + '-' +
         Math.random().toString(36).slice(2, 12);
}

// Convite/aceita só saem com mídia E WebSocket prontos.
function tentarInicio() {
  if (finalizado || inicioEnviado) return;
  if (erroFatal) {
    if (wsPronto) {
      finalizar(erroFatal, papel === 'recebendo'
        ? { avisar: 'chamada_recusada', dadosAviso: { motivo: 'sem_midia' } }
        : {});
    }
    return;
  }
  if (!midiaPronta || !wsPronto) return;
  inicioEnviado = true;
  if (papel === 'chamando') {
    enviar('chamada_convite');
    definirStatus('Chamando ' + nome + '… aguardando aceitar.');
    armarTimeout(nome + ' não respondeu à chamada.');
  } else {
    enviar('chamada_aceita');
    definirStatus('Conectando com ' + nome + '…');
    armarTimeout('A chamada não completou. Tente de novo.');
  }
}

function erroMidia(mensagem) {
  erroFatal = mensagem;
  definirStatus(mensagem);
  if (papel === 'recebendo' && !finalizado) {
    if (wsPronto) {
      finalizar(mensagem, { avisar: 'chamada_recusada', dadosAviso: { motivo: 'sem_midia' } });
    } else {
      // Espera o WS abrir para recusar; se não abrir, encerra assim mesmo.
      setTimeout(function () { finalizar(mensagem); }, 5000);
    }
  } else {
    finalizar(mensagem);
  }
}

function criarPeer() {
  pc = new RTCPeerConnection({
    iceServers: [{
      urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302']
    }]
  });
  pc.ontrack = function (evento) {
    var video = $('videoRemoto');
    if (evento.streams && evento.streams[0]) {
      video.srcObject = evento.streams[0];
    } else {
      if (!video.srcObject) video.srcObject = new MediaStream();
      video.srcObject.addTrack(evento.track);
    }
    $('espera').classList.add('oculto');
  };
  pc.onicecandidate = function (evento) {
    // Trickle ICE: cada candidato vai assim que aparece (null = fim).
    enviar('chamada_ice', evento.candidate ? evento.candidate.toJSON() : null);
  };
  pc.onconnectionstatechange = function () {
    if (!pc || finalizado) return;
    if (pc.connectionState === 'connected') {
      remotoConectado = true;
      if (temporizador) { clearTimeout(temporizador); temporizador = null; }
      definirStatus('Em chamada com ' + nome + '.');
    } else if (pc.connectionState === 'disconnected') {
      definirStatus('Conexão instável… tentando manter a chamada.');
    } else if (pc.connectionState === 'failed') {
      finalizar('A conexão de vídeo falhou. Verifique a internet dos dois lados e tente de novo.',
                { avisar: 'chamada_encerrada' });
    }
  };
}

function aplicarCandidatosPendentes() {
  var fila = candidatosPendentes;
  candidatosPendentes = [];
  return fila.reduce(function (promessa, candidato) {
    return promessa.then(function () {
      return pc.addIceCandidate(candidato).catch(function () { /* candidato velho */ });
    });
  }, Promise.resolve());
}

function adicionarIce(dados) {
  if (!pc || finalizado) return;
  var candidato = dados ? new RTCIceCandidate(dados) : null;
  if (!pc.remoteDescription) {
    candidatosPendentes.push(candidato);
    return;
  }
  pc.addIceCandidate(candidato).catch(function () { /* candidato velho */ });
}

function tratarMensagem(evento) {
  var pacote;
  try { pacote = JSON.parse(evento.data); } catch (e) { return; }
  if (!pacote || pacote.chamada_id !== chamadaId) return;
  if (typeof pacote.de !== 'string' || pacote.de.toLowerCase() !== para) return;
  if (finalizado) return;

  if (pacote.tipo === 'chamada_aceita') {
    // Quem chama só cria a oferta depois que o outro lado aceita.
    if (papel !== 'chamando' || ofertaEnviada || !pc) return;
    ofertaEnviada = true;
    definirStatus('Conectando com ' + nome + '…');
    armarTimeout('A chamada não completou. Tente de novo.');
    pc.createOffer()
      .then(function (oferta) { return pc.setLocalDescription(oferta); })
      .then(function () { enviar('chamada_oferta', pc.localDescription.toJSON()); })
      .catch(function () {
        finalizar('Não consegui iniciar o vídeo da chamada.', { avisar: 'chamada_encerrada' });
      });
  } else if (pacote.tipo === 'chamada_oferta') {
    if (papel !== 'recebendo' || respostaEnviada || !pc) return;
    if (!pacote.dados || pacote.dados.type !== 'offer') return;
    respostaEnviada = true;
    pc.setRemoteDescription(pacote.dados)
      .then(aplicarCandidatosPendentes)
      .then(function () { return pc.createAnswer(); })
      .then(function (resposta) { return pc.setLocalDescription(resposta); })
      .then(function () { enviar('chamada_resposta', pc.localDescription.toJSON()); })
      .catch(function () {
        finalizar('Não consegui iniciar o vídeo da chamada.', { avisar: 'chamada_encerrada' });
      });
  } else if (pacote.tipo === 'chamada_resposta') {
    if (papel !== 'chamando' || !pc || pc.remoteDescription) return;
    if (!pacote.dados || pacote.dados.type !== 'answer') return;
    pc.setRemoteDescription(pacote.dados)
      .then(aplicarCandidatosPendentes)
      .catch(function () {
        finalizar('Não consegui iniciar o vídeo da chamada.', { avisar: 'chamada_encerrada' });
      });
  } else if (pacote.tipo === 'chamada_ice') {
    if ('dados' in pacote) adicionarIce(pacote.dados);
  } else if (pacote.tipo === 'chamada_recusada') {
    finalizar(nome + ' recusou a chamada.');
  } else if (pacote.tipo === 'chamada_indisponivel') {
    finalizar(nome + ' está indisponível no momento.');
  } else if (pacote.tipo === 'chamada_encerrada') {
    finalizar(nome + ' encerrou a chamada.');
  }
  // chamada_convite e tipos desconhecidos: a página ignora
  // (o convite é para o app principal tocar/avisar).
}

function conectarWs() {
  var protocolo = location.protocol === 'https:' ? 'wss:' : 'ws:';
  ws = new WebSocket(protocolo + '//' + location.host +
                     '/ws?token=' + encodeURIComponent(token));
  ws.onopen = function () {
    if (finalizado) { try { ws.close(); } catch (e) { /* já fechado */ } return; }
    wsPronto = true;
    tentarInicio();
  };
  ws.onmessage = tratarMensagem;
  ws.onclose = function () {
    var estavaPronto = wsPronto;
    wsPronto = false;
    if (finalizado) return;
    if (remotoConectado) {
      // A mídia é direta entre os aparelhos: sem sinalização a chamada
      // continua, só o aviso de encerrar pode não chegar ao outro lado.
      definirStatus('Em chamada com ' + nome + ' (a sinalização caiu).');
      return;
    }
    if (erroFatal) { finalizar(erroFatal); return; }
    finalizar(estavaPronto
      ? 'A conexão com o servidor caiu. A chamada foi encerrada.'
      : 'Não consegui conectar ao servidor da chamada.');
  };
}

function atualizarBotoesMidia() {
  var mic = fluxoLocal && fluxoLocal.getAudioTracks()[0];
  var camera = fluxoLocal && fluxoLocal.getVideoTracks()[0];
  $('btnMic').disabled = !mic;
  $('btnCamera').disabled = !camera;
  if (mic) {
    $('btnMic').textContent = mic.enabled ? 'Mutar microfone' : 'Ativar microfone';
    $('btnMic').setAttribute('aria-pressed', String(!mic.enabled));
  }
  if (camera) {
    $('btnCamera').textContent = camera.enabled ? 'Desligar câmera' : 'Ligar câmera';
    $('btnCamera').setAttribute('aria-pressed', String(!camera.enabled));
  }
}

$('btnMic').addEventListener('click', function () {
  var mic = fluxoLocal && fluxoLocal.getAudioTracks()[0];
  if (!mic) return;
  mic.enabled = !mic.enabled;
  atualizarBotoesMidia();
});
$('btnCamera').addEventListener('click', function () {
  var camera = fluxoLocal && fluxoLocal.getVideoTracks()[0];
  if (!camera) return;
  camera.enabled = !camera.enabled;
  atualizarBotoesMidia();
});
$('btnEncerrar').addEventListener('click', function () {
  finalizar('Você encerrou a chamada.', { avisar: 'chamada_encerrada' });
});
window.addEventListener('pagehide', function () {
  if (!finalizado) enviar('chamada_encerrada');
  fecharMidia();
});

function iniciar() {
  var papelValido = papel === 'chamando' || papel === 'recebendo';
  if (!token || !para || !papelValido || (papel === 'recebendo' && !chamadaId)) {
    definirStatus('Link de chamada incompleto. Abra a chamada pelo MSN Recriado.');
    return;
  }
  if (papel === 'chamando' && !chamadaId) chamadaId = gerarChamadaId();
  definirStatus(papel === 'chamando'
    ? 'Preparando câmera e microfone…'
    : 'Preparando câmera e microfone para atender…');
  $('btnEncerrar').disabled = false;

  criarPeer();
  conectarWs();

  var midia = navigator.mediaDevices;
  if (!midia || !midia.getUserMedia) {
    erroMidia('Este navegador não liberou câmera e microfone aqui. ' +
              'A página da chamada precisa estar em HTTPS (ou localhost).');
    return;
  }
  midia.getUserMedia({ video: true, audio: true }).then(function (fluxo) {
    if (finalizado) {
      fluxo.getTracks().forEach(function (trilha) { trilha.stop(); });
      return;
    }
    fluxoLocal = fluxo;
    $('videoLocal').srcObject = fluxo;
    fluxo.getTracks().forEach(function (trilha) { pc.addTrack(trilha, fluxo); });
    midiaPronta = true;
    atualizarBotoesMidia();
    tentarInicio();
  }).catch(function (erro) {
    erroMidia(erro && erro.name === 'NotAllowedError'
      ? 'Permissão de câmera e microfone negada. Libere o acesso e tente de novo.'
      : 'Não consegui acessar a câmera e o microfone deste aparelho.');
  });
}

iniciar();
</script>
</body>
</html>
"""


@app.get("/chamada")
def pagina_chamada():
    """Página da chamada de vídeo; token etc. vão no fragmento da URL."""
    return HTMLResponse(
        content=PAGINA_CHAMADA_HTML,
        headers={
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
            "Content-Security-Policy": (
                "default-src 'none'; script-src 'unsafe-inline'; "
                "style-src 'unsafe-inline'; connect-src ws: wss:; "
                "media-src blob:; img-src data:; base-uri 'none'; "
                "form-action 'none'"
            ),
        },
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
    resultado = []
    for linha in linhas:
        item = dict(linha)
        item["status"] = status_efetivo(item["usuario"], item["status"])
        resultado.append(item)
    return resultado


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
    await avisar_status(eu, forcado="offline" if novo["status"] == "offline" else None)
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
    cancelar_offline(usuario)
    conexoes.setdefault(usuario, set()).add(websocket)
    if status_atual(usuario) == "offline":
        definir_status(usuario, "online")
    await avisar_status(usuario)
    # Quem (re)conectou recebe a presença atual de todo mundo,
    # sem depender de ter carregado /contatos no instante certo.
    await enviar_presenca_para(websocket, usuario)

    try:
        while True:
            pacote = await websocket.receive_json()
            if not isinstance(pacote, dict):
                continue
            tipo = pacote.get("tipo")

            if tipo == "ping":
                # Heartbeat do servico de presenca (celular minimizado).
                # Junto do pong vai a presenca atual: se algum aviso
                # se perdeu, a lista se corrige sozinha em <=30s.
                await websocket.send_json({"tipo": "pong"})
                await enviar_presenca_para(websocket, usuario)

            elif tipo == "presenca":
                # Cliente voltou pra frente / reconectou: ressincroniza.
                await enviar_presenca_para(websocket, usuario)

            elif tipo == "mensagem":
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
                    # Offline de proposito avisa offline mesmo com a
                    # conexao ainda aberta (fecha logo em seguida).
                    await avisar_status(
                        usuario, forcado="offline" if status == "offline" else None
                    )

            elif tipo in TIPOS_CHAMADA:
                # Sinalização WebRTC: só relaya, sem gravar no banco.
                # Exclui a conexão de origem para a mesma conta aberta
                # em dois aparelhos não receber o próprio pacote.
                para = normalizar_usuario(str(pacote.get("para") or ""))
                chamada_id = str(pacote.get("chamada_id") or "").strip()
                if not para or not chamada_id or len(chamada_id) > 200:
                    continue
                saida = {
                    "tipo": tipo,
                    "de": usuario,
                    "para": para,
                    "chamada_id": chamada_id,
                }
                if "dados" in pacote:
                    saida["dados"] = pacote["dados"]
                entregues = await enviar_para(para, saida, excluir=websocket)
                if not entregues:
                    try:
                        await websocket.send_json(
                            {
                                "tipo": "chamada_indisponivel",
                                "para": para,
                                "chamada_id": chamada_id,
                            }
                        )
                    except Exception:
                        pass
            # tipos desconhecidos são ignorados
    except WebSocketDisconnect:
        pass
    finally:
        conexoes.get(usuario, set()).discard(websocket)
        if not conexoes.get(usuario):
            conexoes.pop(usuario, None)
            # Folga: reconectar (rede trocou, app voltou) nao pisca
            # offline. Offline de proposito ja esta gravado.
            if status_atual(usuario) != "offline":
                agendar_offline(usuario)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8765")))
