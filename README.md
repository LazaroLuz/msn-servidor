# MSN Recriado — servidor

Servidor do MSN recriado: **FastAPI + WebSocket + SQLite local**, na porta **8765**.
É ele que o app Android (Kotlin) e o programa do computador (Python/Flet) vão
usar para conversar: cadastro/login, contatos com status e frase, foto de
exibição, mensagens em tempo real, histórico e o famoso **chamar atenção**
(a tela sacudindo).

## Como rodar

Na pasta do servidor:

```powershell
uv add fastapi uvicorn websockets
uv run uvicorn main:app --host 0.0.0.0 --port 8765
```

Pronto: o servidor fica escutando na porta 8765. Os dados ficam no arquivo
`msn.db` (SQLite), criado sozinho na mesma pasta na primeira vez.

Para rodar o teste (cria 2 contas de mentira num banco temporário, manda
mensagem, chama atenção e troca status — não mexe no `msn.db` de verdade):

```powershell
uv add httpx
uv run python teste_servidor.py
```

## Rede local (celular + computador na mesma rede)

Com `--host 0.0.0.0`, outros aparelhos da **mesma rede Wi-Fi** conseguem
conectar usando o IP do computador onde o servidor está rodando, por exemplo:

- HTTP: `http://192.168.0.10:8765`
- WebSocket: `ws://192.168.0.10:8765/ws?token=SEU_TOKEN`

Para descobrir o IP do computador no Windows: `ipconfig` (procure o
"Endereço IPv4"). Se o celular não conectar, confira se o Firewall do Windows
liberou o Python/uvicorn na rede privada.

> Por enquanto é para rede local mesmo (casa). Para usar fora de casa seria
> preciso hospedar o servidor num lugar acessível pela internet e ligar
> HTTPS/WSS — passo futuro, se quiser.

## API

### Cadastro e login

```http
POST /cadastro
{"usuario": "lazaro", "senha": "segredo", "nome": "Lázaro"}
-> {"token": "...", "usuario": "lazaro", "nome": "Lázaro"}

POST /login
{"usuario": "lazaro", "senha": "segredo"}
-> {"token": "...", "usuario": "lazaro", "nome": "Lázaro"}
```

A senha nunca é guardada em texto puro: fica só o hash (PBKDF2-HMAC-SHA256
com salt aleatório). O `token` é aleatório e vai nas chamadas seguintes no
cabeçalho `Authorization: Bearer <token>`.

### Contatos, perfil e histórico (com token)

```http
GET /contatos
Authorization: Bearer <token>
-> [{"usuario": "luana", "nome": "Luana", "status": "online",
     "frase": "oi sumido", "foto_base64": ""}]

POST /perfil
Authorization: Bearer <token>
{"nome": "Lázaro", "frase": "programando", "status": "ocupado", "foto_base64": "..."}

GET /mensagens/luana
Authorization: Bearer <token>
-> [{"de": "lazaro", "para": "luana", "texto": "oi", "quando": "2026-12-17T22:04:07+00:00"}]
```

- `/contatos` lista os **outros** usuários (não você).
- `/perfil` atualiza nome, frase, status e foto de exibição (a foto vai em
  base64, texto puro). Campos omitidos ficam como estão.
- `/mensagens/{usuario}` devolve o histórico da conversa com aquela pessoa,
  dos dois lados, em ordem cronológica.
- Status possíveis: `online`, `ocupado`, `ausente`, `offline`.

### Tempo real (WebSocket)

Conectar em `ws://<ip>:8765/ws?token=<token>`. Ao conectar, o usuário fica
`online`; ao desconectar (sem nenhuma outra conexão aberta), fica `offline`,
e os outros conectados são avisados.

Cliente envia:

```json
{"tipo": "mensagem", "para": "luana", "texto": "oi"}
{"tipo": "atencao", "para": "luana"}
{"tipo": "status", "status": "ocupado"}
```

Servidor envia:

```json
{"tipo": "mensagem", "de": "lazaro", "texto": "oi", "quando": "2026-12-17T22:04:07+00:00"}
{"tipo": "atencao", "de": "lazaro"}
{"tipo": "status", "usuario": "lazaro", "status": "ocupado", "frase": "programando"}
```

Mensagem enviada é salva no histórico mesmo se a outra pessoa estiver
offline (ela vê depois pelo `/mensagens/{usuario}`). O "chamar atenção" só
chega em tempo real, igual ao MSN original.

## Arquivos

- `main.py` — o servidor inteiro (FastAPI + WebSocket + SQLite).
- `teste_servidor.py` — teste automático com 2 contas.
- `requirements.txt` — dependências (para quem preferir `pip`).
- `msn.db` — banco local, criado ao rodar (não precisa apagar para testar).
