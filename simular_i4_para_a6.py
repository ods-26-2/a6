"""
simular_i4_para_a6.py
======================
Simulação simples e realista de captura em tempo real vinda de I4 -> A6 via Kafka:
Envia vários símbolos (glosas) em sequência e demonstra como o A6 identifica
automaticamente quando os símbolos fazem parte da MESMA FRASE (mesmo contexto)
e quando uma frase ACABOU e iniciou OUTRO CONTEXTO!

Cenário simulado:
- CONTEXTO 1 (Frase 1 — intervalos curtos de ~0.5s entre sinais):
    1. Sinal 'ALUNO'   (00.0s -> 01.2s, conf=0.91)
    2. Sinal 'ESTUDAR' (01.6s -> 02.8s, conf=0.89)
    3. Sinal 'ONTEM'   (03.1s -> 04.2s, conf=0.58 - baixa confiança, sugere 'HOJE')
    -> A6 agrega os 3 sinais no mesmo contexto (`frase-001`) e reordena gramaticalmente:
       ['ONTEM', 'ALUNO', 'ESTUDAR']

- PAUSA LONGA DO USUÁRIO (5.5 segundos entre o fim de 'ONTEM' e o início do próximo sinal):
    -> Quando chega o próximo sinal (em 09.7s), o A6 detecta que a pausa (5.5s >= 3.0s)
       encerrou a Frase 1 (`frase-001`) e abre automaticamente um NOVO CONTEXTO (`frase-002`)!

- CONTEXTO 2 (Frase 2 — nova frase + marcador facial interrogativo):
    4. Sinal 'VOCE'    (09.7s -> 10.8s, conf=0.94)
    5. Sinal 'SUCO'    (11.2s -> 12.3s, conf=0.88)
    6. Sinal 'QUERER'  (12.6s -> 13.8s, conf=0.90)
    7. Marcador Facial 'INTERROGATIVA_SN' (10.0s -> 13.8s)
    -> Quando o usuário para de sinalizar (~3.5s de silêncio), o A6 fecha automaticamente
       a Frase 2 (`frase-002`)!
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from kafka_integration import (
    TOPIC_I4_FACIAL_MARKER,
    TOPIC_I4_SIGN,
    TOPIC_SESSION_STARTED,
    build_ods_envelope,
    get_bootstrap_servers,
    utc_iso,
)


def _post_http_ingest(server_url: str, env: dict):
    url = f"{server_url.rstrip('/')}/api/kafka_ingest"
    req = urllib.request.Request(
        url,
        data=json.dumps(env, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status
    except Exception as exc:
        print(f"   [AVISO HTTP] Falha ao enviar para {url}: {exc}")
        return None


def emitir_evento(producer: Producer | None, server_url: str | None, topic: str, key: str, env: dict):
    if producer is not None:
        producer.produce(
            topic,
            key=key.encode("utf-8"),
            value=json.dumps(env, ensure_ascii=False).encode("utf-8"),
        )
        producer.flush(2.0)
    if server_url:
        _post_http_ingest(server_url, env)


def publicar_session_started(producer: Producer | None, session_id: str, started_at: str, server_url: str | None = None):
    env = build_ods_envelope(
        message_type="event",
        schema=TOPIC_SESSION_STARTED,
        producer="P6",
        session_id=session_id,
        payload={
            "session_id": session_id,
            "started_at": started_at,
        },
    )
    emitir_evento(producer, server_url, TOPIC_SESSION_STARTED, session_id, env)


def publicar_sinal_i4(
    producer: Producer | None,
    session_id: str,
    sign: str,
    confidence: float,
    start_at: str,
    end_at: str,
    alternatives: list | None = None,
    signer_id: str = "signer-01",
    server_url: str | None = None,
):
    env = build_ods_envelope(
        message_type="event",
        schema=TOPIC_I4_SIGN,
        producer="I4",
        session_id=session_id,
        payload={
            "sign": sign,
            "confidence": confidence,
            "start_at": start_at,
            "end_at": end_at,
            "alternatives": alternatives or [],
            "signer_id": signer_id,
        },
    )
    emitir_evento(producer, server_url, TOPIC_I4_SIGN, session_id, env)


def main():
    bootstrap = get_bootstrap_servers()
    server_url = os.environ.get("A6_SERVER_URL", "http://127.0.0.1:8080")
    producer: Producer | None = Producer({"bootstrap.servers": bootstrap, "linger.ms": 10})
    kafka_online = False
    try:
        producer.list_topics(timeout=2.5)
        kafka_online = True
    except Exception:
        print(f"[AVISO] Broker Kafka ({bootstrap}) inacessível. Usando fallback HTTP direto -> {server_url}")
        producer = None

    http_fallback = None if kafka_online else server_url
    session_id = f"sessao-realtime-{uuid.uuid4().hex[:6]}"
    t_base = datetime.now(timezone.utc)

    print("=" * 78)
    print(" SIMULAÇÃO COMPLETA: SESSÃO + VÍDEO SINCRONIZADO + SUGESTÃO + CONTEXTO")
    print(f" Modo: {'Kafka (' + bootstrap + ')' if kafka_online else 'HTTP Local (' + server_url + ')'} | Session ID: {session_id}")
    print("=" * 78)

    # =========================================================================
    # 0. INÍCIO DE SESSÃO (`ods.session.started`) -> Sincroniza loop do vídeo
    # =========================================================================
    print("\n--- [0. PUBLICANDO `ods.session.started` PARA SINCRONISMO DE VÍDEO] ---")
    publicar_session_started(producer, session_id, utc_iso(t_base), server_url=http_fallback)
    time.sleep(1.0)

    # =========================================================================
    # CONTEXTO 1 (FRASE 1): Sinais de confiança alta (vídeo continua rodando)
    # =========================================================================
    print("\n--- [ENVIANDO CONTEXTO 1: Sinais seguidos na mesma frase] ---")

    print(" 1) Enviando sinal 'ALUNO' (conf=0.92 - vídeo continua rodando)...")
    publicar_sinal_i4(
        producer, session_id,
        sign="ALUNO", confidence=0.92,
        start_at=utc_iso(t_base), end_at=utc_iso(t_base + timedelta(seconds=1.2)),
        server_url=http_fallback,
    )
    time.sleep(0.8)

    print(" 2) Enviando sinal 'ESTUDAR' (conf=0.89, gap=0.4s -> MESMO CONTEXTO)...")
    publicar_sinal_i4(
        producer, session_id,
        sign="ESTUDAR", confidence=0.89,
        start_at=utc_iso(t_base + timedelta(seconds=1.6)), end_at=utc_iso(t_base + timedelta(seconds=2.8)),
        server_url=http_fallback,
    )
    time.sleep(1.0)

    print(" 3) Enviando sinal 'ONTEM' (conf=0.52 -> DEVE PAUSAR VÍDEO P/ DECISÃO!)...")
    publicar_sinal_i4(
        producer, session_id,
        sign="ONTEM", confidence=0.52,
        start_at=utc_iso(t_base + timedelta(seconds=3.1)), end_at=utc_iso(t_base + timedelta(seconds=4.2)),
        alternatives=[{"sign": "HOJE", "confidence": 0.38}, {"sign": "AMANHA", "confidence": 0.10}],
        server_url=http_fallback,
    )
    print("    -> Aguardando 5s para você visualizar a pausa e escolher a sugestão no navegador...")
    time.sleep(5.0)

    # =========================================================================
    # MUDANÇA DE CONTEXTO (Pausa de 5.5s entre 04.2s e 09.7s >= 3.0s)
    # =========================================================================
    print("\n--- [PAUSA DE 5.5s NOS TIMESTAMPS -> FECHA FRASE 1 E ABRE CONTEXTO 2] ---")

    print(" 4) Enviando sinal 'VOCE' (gap=5.5s -> NOVO CONTEXTO!)...")
    publicar_sinal_i4(
        producer, session_id,
        sign="VOCE", confidence=0.94,
        start_at=utc_iso(t_base + timedelta(seconds=9.7)), end_at=utc_iso(t_base + timedelta(seconds=10.8)),
        server_url=http_fallback,
    )
    time.sleep(0.6)

    print(" 5) Enviando sinal 'SUCO' (conf=0.88, gap=0.4s -> MESMO CONTEXTO 2)...")
    publicar_sinal_i4(
        producer, session_id,
        sign="SUCO", confidence=0.88,
        start_at=utc_iso(t_base + timedelta(seconds=11.2)), end_at=utc_iso(t_base + timedelta(seconds=12.3)),
        server_url=http_fallback,
    )
    time.sleep(0.6)

    print(" 6) Enviando sinal 'QUERER' (conf=0.90, gap=0.3s -> MESMO CONTEXTO 2)...")
    publicar_sinal_i4(
        producer, session_id,
        sign="QUERER", confidence=0.90,
        start_at=utc_iso(t_base + timedelta(seconds=12.6)), end_at=utc_iso(t_base + timedelta(seconds=13.8)),
        server_url=http_fallback,
    )

    print(" 7) Enviando marcador facial 'INTERROGATIVA_SN' para a Frase 2...")
    ev_marker = build_ods_envelope(
        message_type="event",
        schema=TOPIC_I4_FACIAL_MARKER,
        producer="I4",
        session_id=session_id,
        payload={
            "marker": "INTERROGATIVA_SN",
            "confidence": 0.86,
            "start_at": utc_iso(t_base + timedelta(seconds=9.7)),
            "end_at": utc_iso(t_base + timedelta(seconds=13.8)),
        },
    )
    emitir_evento(producer, http_fallback, TOPIC_I4_FACIAL_MARKER, session_id, ev_marker)

    print("\n[OK] Todos os sinais foram enviados!")
    print("-> No terminal do `kafka_integration.py`, você verá:")
    print("   1. A Frase 1 (`frase-001`: ['ONTEM', 'ALUNO', 'ESTUDAR']) fechando assim que o sinal 'VOCE' chega após a pausa de 5.5s;")
    print("   2. A Frase 2 (`frase-002`: ['VOCE', 'SUCO', 'QUERER'] + INTERROGATIVA_SN) fechando sozinha após 3.5s de silêncio!")


if __name__ == "__main__":
    main()
