# MSN no Render — teste grátis, sem cartão

Preparado para o Lázaro testar se as pessoas instalam, sem pagar nada
e sem cartão. **Nada foi publicado ainda** — falta ele criar a conta
grátis no Render e aprovar a subida.

## O detalhe que mudou o plano

O servidor original guarda tudo num arquivo SQLite (`msn.db`).
No plano grátis do Render o disco é temporário: quando o serviço
dorme (15 min sem uso) ou reinicia, **o arquivo some** — contas e
histórico iriam junto.

Por isso esta versão:

- No PC do Lázaro continua igual: SQLite local, nada muda.
- No Render, se existir `DATABASE_URL`, usa o **Postgres grátis**
  do Render (as contas sobrevivem ao sono do serviço).

## Limites honestos do grátis

- O serviço **dorme após 15 min** sem ninguém usando e demora
  **~1 minuto para acordar** na primeira conexão. Quem abrir o app
  depois de um tempo parado espera um pouco no login.
- O **Postgres grátis expira 30 dias** depois de criado. Para um
  teste de "será que as pessoas instalam?", isso basta; se pegar,
  aí sim vale Oracle/VPS ou o plano pago baratinho.
- Sem cartão: se passar do limite grátis, o serviço pausa até o
  mês seguinte em vez de cobrar.

## Como subir (quando o Lázaro aprovar)

1. Criar conta grátis em render.com (pode entrar com o GitHub dele,
   `LazaroLuz`; não pede cartão no plano grátis).
2. Esta pasta precisa estar num repositório do GitHub dele
   (ex.: `msn-servidor`), com o `render.yaml` na raiz.
3. No Render: **New > Blueprint**, escolher o repositório.
   O `render.yaml` já cria o serviço web grátis + o Postgres grátis
   e liga um no outro sozinho (`DATABASE_URL`).
4. Quando terminar, o Render dá um endereço tipo
   `https://msn-lazaro.onrender.com`.
5. No app do celular e no programa do PC, trocar o endereço do
   servidor para esse `https://...` — os dois clientes já convertem
   `https` para `wss` sozinhos. Aí funciona de qualquer lugar,
   sem o PC dele ligado.

## Arquivos

- `main.py` — servidor (SQLite local / Postgres se houver `DATABASE_URL`)
- `render.yaml` — receita do Render (web grátis + Postgres grátis)
- `requirements.txt` — dependências que o Render instala
- `teste_servidor.py` — teste com 2 contas (SQLite temporário)

## Testado

- `teste_servidor.py` passou inteiro nesta versão (cadastro, login,
  contatos, perfil, WebSocket com mensagem/chamar atenção/status,
  histórico) usando o caminho SQLite local.
- O caminho Postgres foi revisado, mas **não rodou contra um
  Postgres de verdade aqui** (não há um neste ambiente) — a primeira
  subida no Render é o teste real dele. Se der erro lá, o log do
  Render mostra e a gente corrige.
