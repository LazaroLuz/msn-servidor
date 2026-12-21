"""
Teste do servidor MSN com TestClient + WebSocket (2 contas).

Rodar (na pasta do servidor):
    uv add httpx        # só para o teste (TestClient usa httpx)
    uv run python teste_servidor.py

Usa um banco SQLite temporário: não mexe no msn.db de verdade.
"""

import os
import tempfile

# Banco temporário ANTES de importar o main.
_fd, _banco_temp = tempfile.mkstemp(prefix="msn-teste-", suffix=".db")
os.close(_fd)
os.environ["MSN_DB"] = _banco_temp
os.environ["MSN_FOLGA_OFFLINE_SEGUNDOS"] = "1"

from fastapi.testclient import TestClient  # noqa: E402

from main import app  # noqa: E402


def main() -> None:
    # O `with` mantém um único portal/event loop: sem ele, dois
    # WebSockets abertos ao mesmo tempo no TestClient travam.
    with TestClient(app) as cliente:

        # --- cadastro de 2 contas -------------------------------------------
        r = cliente.post(
            "/cadastro",
            json={"usuario": "lazaro", "senha": "segredo1", "nome": "Lázaro"},
        )
        assert r.status_code == 200, r.text
        lazaro = r.json()
        assert lazaro["usuario"] == "lazaro" and lazaro["nome"] == "Lázaro" and lazaro["token"]
        print("OK cadastro lazaro")

        r = cliente.post(
            "/cadastro",
            json={"usuario": "luana", "senha": "segredo2", "nome": "Luana"},
        )
        assert r.status_code == 200, r.text
        luana = r.json()
        print("OK cadastro luana")

        # cadastro repetido -> 409; login errado -> 401; login certo -> token novo
        r = cliente.post(
            "/cadastro",
            json={"usuario": "lazaro", "senha": "outra", "nome": "Outro"},
        )
        assert r.status_code == 409, r.text
        r = cliente.post("/login", json={"usuario": "lazaro", "senha": "errada"})
        assert r.status_code == 401, r.text
        r = cliente.post("/login", json={"usuario": "lazaro", "senha": "segredo1"})
        assert r.status_code == 200 and r.json()["token"], r.text
        print("OK cadastro repetido (409), login errado (401), login certo")

        cab_lazaro = {"Authorization": f"Bearer {lazaro['token']}"}
        cab_luana = {"Authorization": f"Bearer {luana['token']}"}

        # sem token -> 401
        assert cliente.get("/contatos").status_code == 401

        # --- contatos + perfil ----------------------------------------------
        r = cliente.get("/contatos", headers=cab_lazaro)
        assert r.status_code == 200, r.text
        contatos = r.json()
        assert [c["usuario"] for c in contatos] == ["luana"], contatos
        assert contatos[0]["status"] == "offline"
        assert set(contatos[0]) == {"usuario", "nome", "status", "frase", "foto_base64"}
        print("OK /contatos (só os outros, luana offline)")

        r = cliente.post(
            "/perfil",
            headers=cab_luana,
            json={"nome": "Luana", "frase": "oi sumido", "status": "online", "foto_base64": "Zm90by10ZXN0ZQ=="},
        )
        assert r.status_code == 200, r.text
        contatos = cliente.get("/contatos", headers=cab_lazaro).json()
        assert contatos[0]["frase"] == "oi sumido", contatos
        assert contatos[0]["foto_base64"] == "Zm90by10ZXN0ZQ==", contatos
        print("OK /perfil (frase aparece nos contatos)")

        # --- WebSocket: mensagem, atenção e status ---------------------------
        with cliente.websocket_connect(f"/ws?token={lazaro['token']}") as ws_lazaro:
            # ao conectar, lazaro recebe a foto da presenca: luana sem
            # conexao conta offline, mesmo com "online" salvo no perfil
            foto = ws_lazaro.receive_json()
            assert foto["tipo"] == "status" and foto["usuario"] == "luana", foto
            assert foto["status"] == "offline", foto
            print("OK foto de presenca ao conectar (sem conexao = offline):", foto)
            with cliente.websocket_connect(f"/ws?token={luana['token']}") as ws_luana:
                # luana recebe a foto dela: lazaro conectado = online
                foto = ws_luana.receive_json()
                assert foto["usuario"] == "lazaro" and foto["status"] == "online", foto
                # luana conectou -> lazaro recebe aviso de status online dela
                aviso = ws_lazaro.receive_json()
                assert aviso == {
                    "tipo": "status",
                    "usuario": "luana",
                    "status": "online",
                    "frase": "oi sumido",
                    "nome": "Luana",
                    "foto_base64": "Zm90by10ZXN0ZQ==",
                }, aviso
                print("OK WS status online ao conectar:", aviso)

                # mensagem lazaro -> luana
                ws_lazaro.send_json(
                    {"tipo": "mensagem", "para": "luana", "texto": "oi amor da minha vida"}
                )
                recebida = ws_luana.receive_json()
                assert recebida["tipo"] == "mensagem", recebida
                assert recebida["de"] == "lazaro", recebida
                assert recebida["texto"] == "oi amor da minha vida", recebida
                assert recebida["quando"], recebida
                print("OK WS mensagem:", recebida)

                # resposta luana -> lazaro
                ws_luana.send_json({"tipo": "mensagem", "para": "lazaro", "texto": "oii"})
                recebida = ws_lazaro.receive_json()
                assert recebida["de"] == "luana" and recebida["texto"] == "oii", recebida
                print("OK WS resposta:", recebida)

                # chamar atenção (nudge) lazaro -> luana
                ws_lazaro.send_json({"tipo": "atencao", "para": "luana"})
                nudge = ws_luana.receive_json()
                assert nudge == {"tipo": "atencao", "de": "lazaro"}, nudge
                print("OK WS atenção:", nudge)

                # troca de status luana -> ocupado, lazaro é avisado
                ws_luana.send_json({"tipo": "status", "status": "ocupado"})
                aviso = ws_lazaro.receive_json()
                assert aviso["tipo"] == "status" and aviso["usuario"] == "luana", aviso
                assert aviso["status"] == "ocupado" and aviso["frase"] == "oi sumido", aviso
                print("OK WS troca de status:", aviso)

            # luana desconectou -> folga de presenca: ainda nao offline
            contatos = cliente.get("/contatos", headers=cab_lazaro).json()
            assert contatos[0]["status"] == "ocupado", contatos
            print("OK folga de presenca (desconectou e nao piscou offline)")
            # ping do servico de presenca -> pong
            ws_lazaro.send_json({"tipo": "ping"})
            assert ws_lazaro.receive_json() == {"tipo": "pong"}
            # junto do pong vem a foto da presenca (luana na folga: ocupado)
            foto = ws_lazaro.receive_json()
            assert foto["usuario"] == "luana" and foto["status"] == "ocupado", foto
            print("OK ping/pong da presenca (+ foto atual)")
            import time as _time
            _time.sleep(1.4)
            contatos = cliente.get("/contatos", headers=cab_lazaro).json()
            assert contatos[0]["status"] == "offline", contatos
            print("OK offline depois da folga")
            # o aviso de offline da folga tambem chegou pelo WebSocket
            aviso = ws_lazaro.receive_json()
            assert aviso["usuario"] == "luana" and aviso["status"] == "offline", aviso

            # Reconectou: aviso online de novo pros dois lados, e
            # status salvo "offline" com conexao viva nao engana
            # ninguem (era o bug: um via online, outro offline).
            with cliente.websocket_connect(f"/ws?token={luana['token']}") as ws_luana2:
                aviso = ws_lazaro.receive_json()
                assert aviso["usuario"] == "luana" and aviso["status"] == "online", aviso
                foto = ws_luana2.receive_json()
                assert foto["usuario"] == "lazaro" and foto["status"] == "online", foto
                ws_luana2.send_json({"tipo": "status", "status": "offline"})
                aviso = ws_lazaro.receive_json()
                assert aviso["usuario"] == "luana" and aviso["status"] == "offline", aviso
                contatos = cliente.get("/contatos", headers=cab_lazaro).json()
                assert contatos[0]["status"] == "online", contatos
                print("OK conectado manda na presenca (salvo offline nao engana)")
                # pedido explicito de ressincronizar devolve a foto atual
                ws_luana2.send_json({"tipo": "presenca"})
                foto = ws_luana2.receive_json()
                assert foto["usuario"] == "lazaro" and foto["status"] == "online", foto
                ws_luana2.send_json({"tipo": "status", "status": "online"})
                aviso = ws_lazaro.receive_json()
                assert aviso["status"] == "online", aviso
                print("OK ressincronizar presenca (tipo presenca)")

        # --- histórico --------------------------------------------------------
        r = cliente.get("/mensagens/luana", headers=cab_lazaro)
        assert r.status_code == 200, r.text
        historico = r.json()
        assert [(m["de"], m["para"], m["texto"]) for m in historico] == [
            ("lazaro", "luana", "oi amor da minha vida"),
            ("luana", "lazaro", "oii"),
        ], historico
        assert all(m["quando"] for m in historico)
        # o outro lado enxerga o mesmo histórico
        assert cliente.get("/mensagens/lazaro", headers=cab_luana).json() == historico
        print("OK /mensagens/luana (histórico dos dois lados):", historico)

        # --- página da chamada ----------------------------------------------
        r = cliente.get("/chamada")
        assert r.status_code == 200, r.text
        assert r.headers["content-type"].startswith("text/html"), r.headers
        assert r.headers["cache-control"] == "no-store", r.headers
        pagina = r.text
        for trecho in (
            "getUserMedia",
            "RTCPeerConnection",
            "stun:stun.l.google.com:19302",
            "stun:stun1.l.google.com:19302",
            "chamada_convite",
            "chamada_aceita",
            "chamada_oferta",
            "chamada_resposta",
            "chamada_ice",
            "chamada_encerrada",
            "45000",
            "textContent",
        ):
            assert trecho in pagina, trecho
        assert "innerHTML" not in pagina  # nome do contato só via textContent
        print("OK GET /chamada (página WebRTC)")

        # --- sinalização de chamada ------------------------------------------
        r = cliente.post(
            "/cadastro",
            json={"usuario": "maria", "senha": "segredo3", "nome": "Maria"},
        )
        assert r.status_code == 200, r.text
        maria = r.json()

        with cliente.websocket_connect(f"/ws?token={lazaro['token']}") as ws_lazaro:
            # foto de presenca ao conectar (luana na folga, maria offline)
            fotos = [ws_lazaro.receive_json() for _ in range(2)]
            assert {f["usuario"] for f in fotos} == {"luana", "maria"}, fotos
            # segunda conexão da MESMA conta (PC + celular, por exemplo)
            with cliente.websocket_connect(f"/ws?token={lazaro['token']}") as ws_lazaro2:
                fotos = [ws_lazaro2.receive_json() for _ in range(2)]
                assert {f["usuario"] for f in fotos} == {"luana", "maria"}, fotos
                with cliente.websocket_connect(f"/ws?token={luana['token']}") as ws_luana:
                    # foto da luana: lazaro online, maria offline
                    fotos = [ws_luana.receive_json() for _ in range(2)]
                    por_usuario = {f["usuario"]: f["status"] for f in fotos}
                    assert por_usuario == {"lazaro": "online", "maria": "offline"}, fotos
                    # luana conectou -> aviso de status nas duas conexões do lazaro
                    for ws in (ws_lazaro, ws_lazaro2):
                        aviso = ws.receive_json()
                        assert aviso["tipo"] == "status" and aviso["usuario"] == "luana", aviso
                        assert aviso["status"] == "online", aviso

                    chamada_id = "chamada-teste-1"

                    # convite lazaro -> luana (de injetado, dados relayados)
                    ws_lazaro.send_json(
                        {
                            "tipo": "chamada_convite",
                            "para": "luana",
                            "chamada_id": chamada_id,
                            "dados": {"nome": "Lázaro"},
                        }
                    )
                    pacote = ws_luana.receive_json()
                    assert pacote == {
                        "tipo": "chamada_convite",
                        "de": "lazaro",
                        "para": "luana",
                        "chamada_id": chamada_id,
                        "dados": {"nome": "Lázaro"},
                    }, pacote

                    # aceita luana -> lazaro chega nas DUAS conexões dele
                    ws_luana.send_json(
                        {"tipo": "chamada_aceita", "para": "lazaro", "chamada_id": chamada_id}
                    )
                    for ws in (ws_lazaro, ws_lazaro2):
                        pacote = ws.receive_json()
                        assert pacote == {
                            "tipo": "chamada_aceita",
                            "de": "luana",
                            "para": "lazaro",
                            "chamada_id": chamada_id,
                        }, pacote
                    print("OK sinalização convite/aceita")

                    # oferta -> resposta -> ICE dos dois lados (dados null incluso)
                    ws_lazaro.send_json(
                        {
                            "tipo": "chamada_oferta",
                            "para": "luana",
                            "chamada_id": chamada_id,
                            "dados": {"type": "offer", "sdp": "sdp-fake"},
                        }
                    )
                    pacote = ws_luana.receive_json()
                    assert pacote["tipo"] == "chamada_oferta" and pacote["de"] == "lazaro", pacote
                    assert pacote["dados"] == {"type": "offer", "sdp": "sdp-fake"}, pacote

                    ws_luana.send_json(
                        {
                            "tipo": "chamada_resposta",
                            "para": "lazaro",
                            "chamada_id": chamada_id,
                            "dados": {"type": "answer", "sdp": "sdp-fake-2"},
                        }
                    )
                    for ws in (ws_lazaro, ws_lazaro2):
                        pacote = ws.receive_json()
                        assert pacote["tipo"] == "chamada_resposta", pacote
                        assert pacote["de"] == "luana", pacote
                        assert pacote["dados"]["type"] == "answer", pacote

                    ws_luana.send_json(
                        {
                            "tipo": "chamada_ice",
                            "para": "lazaro",
                            "chamada_id": chamada_id,
                            "dados": {"candidate": "candidate:fake", "sdpMid": "0"},
                        }
                    )
                    for ws in (ws_lazaro, ws_lazaro2):
                        pacote = ws.receive_json()
                        assert pacote["tipo"] == "chamada_ice" and pacote["de"] == "luana", pacote

                    ws_lazaro.send_json(
                        {
                            "tipo": "chamada_ice",
                            "para": "luana",
                            "chamada_id": chamada_id,
                            "dados": None,
                        }
                    )
                    pacote = ws_luana.receive_json()
                    assert pacote["tipo"] == "chamada_ice", pacote
                    assert "dados" in pacote and pacote["dados"] is None, pacote
                    print("OK sinalização oferta/resposta/ice")

                    # mesma conta em 2 aparelhos: origem NÃO recebe o próprio pacote
                    ws_lazaro.send_json(
                        {
                            "tipo": "chamada_convite",
                            "para": "lazaro",
                            "chamada_id": "chamada-propria",
                        }
                    )
                    pacote = ws_lazaro2.receive_json()
                    assert pacote["tipo"] == "chamada_convite", pacote
                    assert pacote["de"] == "lazaro" and pacote["para"] == "lazaro", pacote
                    assert pacote["chamada_id"] == "chamada-propria", pacote
                    # se a origem recebesse cópia, ela estaria na fila antes deste ICE
                    ws_lazaro2.send_json(
                        {
                            "tipo": "chamada_ice",
                            "para": "lazaro",
                            "chamada_id": "chamada-propria",
                            "dados": {"candidate": "candidate:proprio"},
                        }
                    )
                    pacote = ws_lazaro.receive_json()
                    assert pacote["tipo"] == "chamada_ice", pacote
                    assert pacote["dados"] == {"candidate": "candidate:proprio"}, pacote
                    print("OK mesma conta em 2 aparelhos (origem excluída)")

                    # destinatário offline -> chamada_indisponivel para o remetente
                    ws_lazaro.send_json(
                        {
                            "tipo": "chamada_convite",
                            "para": "maria",
                            "chamada_id": "chamada-offline",
                        }
                    )
                    pacote = ws_lazaro.receive_json()
                    assert pacote == {
                        "tipo": "chamada_indisponivel",
                        "para": "maria",
                        "chamada_id": "chamada-offline",
                    }, pacote
                    print("OK chamada_indisponivel (destinatário offline)")

                    # recusada + encerrada (a encerrada ser o próximo pacote da
                    # luana também prova que ela não recebeu os pacotes alheios)
                    ws_luana.send_json(
                        {"tipo": "chamada_recusada", "para": "lazaro", "chamada_id": chamada_id}
                    )
                    for ws in (ws_lazaro, ws_lazaro2):
                        pacote = ws.receive_json()
                        assert pacote["tipo"] == "chamada_recusada" and pacote["de"] == "luana", pacote

                    ws_lazaro.send_json(
                        {"tipo": "chamada_encerrada", "para": "luana", "chamada_id": chamada_id}
                    )
                    pacote = ws_luana.receive_json()
                    assert pacote["tipo"] == "chamada_encerrada" and pacote["de"] == "lazaro", pacote
                    print("OK sinalização recusada/encerrada")

        # só a origem conectada (mesma conta, 1 aparelho) -> indisponível
        with cliente.websocket_connect(f"/ws?token={maria['token']}") as ws_maria:
            # foto de presenca ao conectar (lazaro e luana, na folga)
            fotos = [ws_maria.receive_json() for _ in range(2)]
            assert {f["usuario"] for f in fotos} == {"lazaro", "luana"}, fotos
            ws_maria.send_json(
                {"tipo": "chamada_convite", "para": "maria", "chamada_id": "chamada-sozinha"}
            )
            pacote = ws_maria.receive_json()
            assert pacote == {
                "tipo": "chamada_indisponivel",
                "para": "maria",
                "chamada_id": "chamada-sozinha",
            }, pacote
        print("OK chamada_indisponivel (só a origem conectada)")

        # sinalização não é gravada: histórico continua só as 2 mensagens
        historico_depois = cliente.get("/mensagens/luana", headers=cab_lazaro).json()
        assert historico_depois == historico, historico_depois
        print("OK sinalização não gravada no banco")

        print("\nTODOS OS TESTES PASSARAM ✅")


if __name__ == "__main__":
    try:
        main()
    finally:
        try:
            os.unlink(_banco_temp)
        except OSError:
            pass
