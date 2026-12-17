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
            with cliente.websocket_connect(f"/ws?token={luana['token']}") as ws_luana:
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

            # luana desconectou -> volta a ficar offline nos contatos do lazaro
            contatos = cliente.get("/contatos", headers=cab_lazaro).json()
            assert contatos[0]["status"] == "offline", contatos
            print("OK offline ao desconectar")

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

        print("\nTODOS OS TESTES PASSARAM ✅")


if __name__ == "__main__":
    try:
        main()
    finally:
        try:
            os.unlink(_banco_temp)
        except OSError:
            pass
