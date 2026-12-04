"""
servidor_a6.py
===============
Servidor Web Completo da Aplicação A6 (Camada 4 · Libras · Arquitetura 6c).

Roda 100% em nuvem ou localmente sem depender de bibliotecas extras além do Python padrão + confluent-kafka!
Integra todas as 6 atividades de A6 em uma única aplicação web acessível (`http://localhost:8080`):
1. Gramática e Léxico (`LEXICON` de 100 sinais + reordenação [TEMPO] + [SUJEITO] + [OBJETO] + [VERBO]).
2. Conjunto fechado de Marcadores Gramaticais Faciais (`INTERROGATIVA_QU`, `INTERROGATIVA_SN`, `NEGACAO`, `AFIRMACAO`, `INTENSIDADE`, `NEUTRO`).
3. Controle de Velocidade (`speed_factor`: 0.5x a 2.0x) em `ods.s6.synthesis.command`.
4. Marcadores Gramaticais na Saída (com `start_ms` e `end_ms` retornados na reply de S6).
5. Sugestão de Correção somente com palavras (pré-validação antes do S6 + `alternatives` de I4 + `unknown_signs` de S6).
6. Renderização do Avatar 3D no navegador (Three.js / `<model-viewer>` carregando `.glb` + player de trajetória 2D/3D dos keypoints).

Inclui ainda:
- Thread do Consumidor Kafka de A6 (`kafka_integration.py`) rodando em background.
- Thread do Mock de S6 e I4 (`mock_s6_e_i4.py`) opcional em background (assim nunca dá timeout mesmo se S6/I4 estiverem desligados!).

Uso:
    python servidor_a6.py --port 8080
"""

from __future__ import annotations

import argparse
import json
import logging
import mimetypes
import os
import subprocess
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

from kafka_integration import (
    TOPIC_I4_CAPTURE_CMD,
    TOPIC_I4_FACIAL_MARKER,
    TOPIC_I4_SIGN,
    TOPIC_S6_SYNTHESIS_CMD,
    LibrasCorrectionKafkaWorker,
    build_ods_envelope,
    get_bootstrap_servers,
)
from mock_s6_e_i4 import MockS6AndI4Service
from sugestao_correcao_pipeline import LibrasCorrectionPipeline, normalize_gloss

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
log = logging.getLogger("a6.servidor")

BASE_DIR = Path(__file__).parent


def _load_env_file(env_path: Path):
    """Carrega variáveis do arquivo .env para os.environ (sem sobrescrever variáveis já definidas)."""
    if not env_path.is_file():
        return
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val
    except Exception as exc:
        log.warning("Falha ao ler .env (%s): %s", env_path, exc)


_load_env_file(BASE_DIR / ".env")


class A6ApplicationBackend:
    """Orquestra estado em tempo real da Aplicação A6, Barramento Kafka e Mock de S6/I4."""

    def __init__(self, start_kafka: bool = True, start_mock_neighbors: bool = True):
        self.pipeline = LibrasCorrectionPipeline()
        self.worker = LibrasCorrectionKafkaWorker(
            pipeline=self.pipeline,
            pause_threshold_sec=3.0,
            realtime_idle_timeout_sec=3.5,
            async_qwen=True,
        )
        self.mock_service = MockS6AndI4Service()

        self.recent_events: List[Dict[str, Any]] = []
        self.synthesis_history: List[Dict[str, Any]] = []
        self.capture_history: List[Dict[str, Any]] = []
        self.kafka_connected = False
        self._lock = threading.Lock()

        def _run_idle_flusher():
            while True:
                time.sleep(0.8)
                try:
                    for closed in self.worker.aggregator.flush_idle_contexts(self.worker.get_pending_context_ids()):
                        self.worker._salvar_frase_fechada(closed)
                except Exception:
                    pass

        threading.Thread(target=_run_idle_flusher, daemon=True).start()

        if start_kafka:
            self._start_background_threads(start_mock_neighbors)

    def _start_background_threads(self, start_mock: bool):
        def _run_a6_consumer():
            try:
                self.worker.initialize()
                # Testa conectividade real com o broker antes de marcar como conectado
                self.worker._consumer.list_topics(timeout=2.5)
                self.kafka_connected = True
                self.worker._running = True
                while self.worker._running:
                    msg = self.worker._consumer.poll(1.0)
                    if msg is None:
                        for closed in self.worker.aggregator.flush_idle_contexts(self.worker.get_pending_context_ids()):
                            self.worker._salvar_frase_fechada(closed)
                        continue
                    if msg.error():
                        continue
                    res = self.worker.process_message(msg.value())
                    if res is not None:
                        if isinstance(res, dict) and res.get("trajectory_ref"):
                            self._handle_s6_reply_trajectory(res["trajectory_ref"])
                        with self._lock:
                            self.recent_events.insert(0, {
                                "timestamp": time.strftime("%H:%M:%S"),
                                "result": res,
                            })
                            self.recent_events = self.recent_events[:30]
            except Exception as exc:
                log.warning("Kafka Consumer A6 em modo offline/local: %s", exc)
                self.kafka_connected = False

        t_a6 = threading.Thread(target=_run_a6_consumer, daemon=True)
        t_a6.start()

        if start_mock:
            def _run_mock():
                try:
                    self.mock_service.run()
                except Exception as exc:
                    log.warning("Mock S6/I4 offline no Kafka (usando resposta direta em memória): %s", exc)

            t_mock = threading.Thread(target=_run_mock, daemon=True)
            t_mock.start()

    # =========================================================================
    # AÇÃO 1: Traduzir Português -> Libras (A6 -> S6)
    # =========================================================================
    def translate_pt_to_libras(
        self,
        text: str,
        speed_factor: float = 1.0,
        explicit_marker: Optional[str] = None,
        force_raw_glosses: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        prep = self.pipeline.prepare_synthesis_command(
            input_words_or_sentence=text,
            speed_factor=speed_factor,
            explicit_marker=explicit_marker if explicit_marker != "AUTO" else None,
            auto_apply_top_suggestion=(force_raw_glosses is None),
        )

        if force_raw_glosses is not None:
            prep["s6_command_payload"]["glosses"] = force_raw_glosses

        cmd_env = build_ods_envelope(
            message_type="command",
            schema=TOPIC_S6_SYNTHESIS_CMD,
            target="S6",
            session_id="web-session",
            payload=prep["s6_command_payload"],
        )

        # Publica no Kafka real se conectado
        if self.kafka_connected and self.worker._producer:
            try:
                self.worker._producer.produce(
                    topic=TOPIC_S6_SYNTHESIS_CMD,
                    key=cmd_env["message_id"].encode("utf-8"),
                    value=json.dumps(cmd_env, ensure_ascii=False).encode("utf-8"),
                )
                self.worker._producer.flush(2.0)
            except Exception as exc:
                log.warning("Erro ao publicar no Kafka: %s", exc)

        # Garante resposta imediata processando pelo handler S6 (real/mock)
        reply_payload = self.mock_service.handle_s6_synthesis_command(cmd_env)
        eval_reply = self.pipeline.evaluate_s6_synthesis_reply(reply_payload)

        # Carrega os quadros da trajetória gerada para animar o canvas/avatar no navegador
        traj_ref = reply_payload.get("trajectory_ref", "")
        traj_filename = traj_ref.split("/")[-1] if "/" in traj_ref else ""
        traj_path = self.mock_service.trajectory_dir / traj_filename
        traj_frames = []
        glb_url = "/avatar/saida/aluno_corrigido.glb"

        if traj_path.exists():
            try:
                traj_doc = json.loads(traj_path.read_text(encoding="utf-8"))
                traj_frames = traj_doc.get("frames", [])
            except Exception:
                pass

            # Gera o .glb animado para o avatar 3D no navegador
            candidatos_py = [
                BASE_DIR / ".venv" / "blender" / "bin" / "python",
                BASE_DIR / ".venv" / "blender" / "Scripts" / "python.exe",
                BASE_DIR / "envs" / "blender" / "bin" / "python",
                BASE_DIR / "envs" / "blender" / "Scripts" / "python.exe",
            ]
            py_blender = next((str(p) for p in candidatos_py if p.exists() or p.is_symlink()), None)
            if py_blender:
                try:
                    cmd = [py_blender, str(BASE_DIR / "avatar" / "generate_video.py"), "--arquivo", str(traj_path)]
                    log.info("Sintetizando avatar 3D para a nova trajetória '%s'...", traj_path.name)
                    t0 = time.time()
                    proc = subprocess.run(cmd, timeout=30, capture_output=True, text=True)
                    dt = time.time() - t0
                    if proc.returncode == 0:
                        target_glb = BASE_DIR / "avatar" / "saida" / f"{traj_path.stem}.glb"
                        if target_glb.exists():
                            glb_url = f"/avatar/saida/{traj_path.stem}.glb"
                        else:
                            glb_url = f"/avatar/saida/aluno_corrigido.glb?t={int(time.time()*1000)}"
                        log.info("Avatar 3D (.glb) gerado com sucesso em %.1fs: %s", dt, glb_url)
                    else:
                        log.warning("generate_video.py falhou (código %d): %s", proc.returncode, proc.stderr)
                except Exception as exc:
                    log.warning("Falha ao gerar GLB com Blender: %s", exc)

        record = {
            "timestamp": time.strftime("%H:%M:%S"),
            "preparation": prep,
            "s6_command_envelope": cmd_env,
            "s6_reply_payload": reply_payload,
            "s6_reply_evaluation": eval_reply,
            "trajectory_preview_frames": traj_frames,
            "trajectory_filename": traj_filename,
            "glb_url": glb_url,
        }
        with self._lock:
            self.synthesis_history.insert(0, record)
            self.synthesis_history = self.synthesis_history[:15]
        return record

    # =========================================================================
    # AÇÃO 2: Simular recepção de sinal de I4 (`ods.i4.sign`) em Tempo Real
    # =========================================================================
    def inject_i4_sign(
        self,
        sign: str,
        confidence: float,
        alternatives: List[Dict[str, Any]],
        facial_marker: Optional[str] = None,
        gap_seconds: float = 0.5,
    ) -> Dict[str, Any]:
        session_id = "web-realtime-session"
        ctx = self.worker.aggregator.active_contexts.get(session_id)
        base_epoch = (ctx["last_end_epoch"] if (ctx and ctx["last_end_epoch"]) else time.time()) + float(gap_seconds)
        start_iso = datetime_from_epoch(base_epoch)
        end_iso = datetime_from_epoch(base_epoch + 1.1)

        ev_sign = build_ods_envelope(
            message_type="event",
            schema=TOPIC_I4_SIGN,
            producer="I4",
            session_id=session_id,
            payload={
                "sign": sign,
                "confidence": float(confidence),
                "start_at": start_iso,
                "end_at": end_iso,
                "alternatives": alternatives,
                "signer_id": "signer-01",
            },
        )

        # Publica no Kafka real se conectado, ou processa diretamente
        raw_bytes = json.dumps(ev_sign, ensure_ascii=False).encode("utf-8")
        if self.kafka_connected and self.worker._producer:
            try:
                self.worker._producer.produce(TOPIC_I4_SIGN, key=session_id.encode("utf-8"), value=raw_bytes)
                self.worker._producer.flush(1.5)
            except Exception:
                pass

        res = self.worker.process_message(raw_bytes)

        if facial_marker and facial_marker != "NEUTRO":
            ev_mark = build_ods_envelope(
                message_type="event",
                schema=TOPIC_I4_FACIAL_MARKER,
                producer="I4",
                session_id=session_id,
                payload={
                    "marker": facial_marker,
                    "confidence": 0.88,
                    "start_at": start_iso,
                    "end_at": end_iso,
                },
            )
            self.worker.process_message(json.dumps(ev_mark).encode("utf-8"))

        with self._lock:
            self.recent_events.insert(0, {
                "timestamp": time.strftime("%H:%M:%S"),
                "result": res,
            })
            self.recent_events = self.recent_events[:30]
        return res or {}

    def apply_user_suggestion_on_active_context(self, original_gloss: str, chosen_gloss: str) -> Dict[str, Any]:
        """Permite ao usuário clicar em uma sugestão alternativa na interface para corrigir o sinal de baixa confiança."""
        orig_norm = normalize_gloss(original_gloss)
        chosen_norm = normalize_gloss(chosen_gloss)
        chosen_cat = self.pipeline.lexicon_signs.get(chosen_norm, "OBJETO")
        for ctx in self.worker.aggregator.active_contexts.values():
            changed_ctx = False
            for i, g in enumerate(ctx["glosses"]):
                if g == orig_norm:
                    ctx["glosses"][i] = chosen_norm
                    ctx["categories"][i] = chosen_cat
                    changed_ctx = True
                    if i < len(ctx.get("signs_detail", [])):
                        ctx["signs_detail"][i]["gloss"] = chosen_norm
                        ctx["signs_detail"][i]["category"] = chosen_cat
                        ctx["signs_detail"][i]["needs_suggestion"] = False
            if changed_ctx:
                ctx["last_wallclock_time"] = time.time()
        for sent in self.worker.aggregator.closed_sentences:
            changed_sent = False
            for i, g in enumerate(sent["raw_gloss_sequence"]):
                if g == orig_norm:
                    sent["raw_gloss_sequence"][i] = chosen_norm
                    changed_sent = True
                    if i < len(sent.get("signs_detail", [])):
                        sent["signs_detail"][i]["gloss"] = chosen_norm
                        sent["signs_detail"][i]["category"] = chosen_cat
                        sent["signs_detail"][i]["needs_suggestion"] = False
            if changed_sent:
                sent["grammatical_gloss_sequence"], _ = self.pipeline.reorganize_syntax(sent["raw_gloss_sequence"])
                self.worker.aggregator.trigger_qwen_for_closed_sentence(sent)
        for s in self.worker.pending_suggestions:
            if s.get("status") == "pending" and normalize_gloss(s.get("original_gloss", "")) == orig_norm:
                s["status"] = "resolved"
                s["chosen_gloss"] = chosen_norm
        return {"status": "OK", "replaced": original_gloss, "with": chosen_gloss}

    def _handle_s6_reply_trajectory(self, trajectory_ref: str):
        """Copia a trajetória gerada pelo S6 (via pasta local, HTTP ou docker cp em S6_CONTAINER) e gera o .glb."""
        def _worker():
            try:
                from avatar.servico_avatar import buscar_trajetoria
                entry_dir = BASE_DIR / "avatar" / "entry"
                traj_path = buscar_trajetoria(trajectory_ref, entry_dir)
                candidatos_py = [
                    BASE_DIR / ".venv" / "blender" / "bin" / "python",
                    BASE_DIR / ".venv" / "blender" / "Scripts" / "python.exe",
                    BASE_DIR / "envs" / "blender" / "bin" / "python",
                    BASE_DIR / "envs" / "blender" / "Scripts" / "python.exe",
                ]
                py_blender = next((str(p) for p in candidatos_py if p.exists() or p.is_symlink()), None)
                if py_blender and traj_path.is_file():
                    cmd = [py_blender, str(BASE_DIR / "avatar" / "generate_video.py"), "--arquivo", str(traj_path)]
                    subprocess.run(cmd, timeout=30, capture_output=True, text=True)
            except Exception as exc:
                log.warning("Falha ao processar trajectory_ref '%s' do S6: %s", trajectory_ref, exc)

        threading.Thread(target=_worker, daemon=True).start()

    def ingest_ods_event(self, envelope: Dict[str, Any]) -> Dict[str, Any]:
        """Processa um envelope ODS recebido diretamente via HTTP (fallback quando Kafka está offline)."""
        raw_bytes = json.dumps(envelope, ensure_ascii=False).encode("utf-8")
        res = self.worker.process_message(raw_bytes)
        if res is not None:
            if isinstance(res, dict) and res.get("trajectory_ref"):
                self._handle_s6_reply_trajectory(res["trajectory_ref"])
            with self._lock:
                self.recent_events.insert(0, {
                    "timestamp": time.strftime("%H:%M:%S"),
                    "result": res,
                })
                self.recent_events = self.recent_events[:30]
        return {"status": "OK", "result": res}

    def resolve_suggestion(
        self,
        suggestion_id: str,
        chosen_gloss: Optional[str] = None,
        action: str = "choose",
    ) -> Dict[str, Any]:
        """Confirma a escolha do usuário para uma sugestão pendente e atualiza agregador/histórico."""
        target = next((s for s in self.worker.pending_suggestions if s["id"] == suggestion_id), None)
        if not target:
            return {"status": "NOT_FOUND", "error": f"Sugestão '{suggestion_id}' não encontrada."}

        orig_norm = normalize_gloss(target["original_gloss"])
        cid = target["context_id"]
        idx = target.get("sign_index")

        if action in ("keep", "ignore") or not chosen_gloss:
            final_gloss = orig_norm
            target["status"] = "ignored" if action == "ignore" else "kept"
            target["chosen_gloss"] = final_gloss
            for ctx in self.worker.aggregator.active_contexts.values():
                if ctx["context_id"] == cid:
                    ctx["last_wallclock_time"] = time.time()
                    if isinstance(idx, int) and 0 <= idx < len(ctx["signs_detail"]):
                        ctx["signs_detail"][idx]["needs_suggestion"] = False
            for sent in self.worker.aggregator.closed_sentences:
                if sent["context_id"] == cid and isinstance(idx, int) and 0 <= idx < len(sent.get("signs_detail", [])):
                    sent["signs_detail"][idx]["needs_suggestion"] = False
            return {"status": "OK", "suggestion": target}

        chosen_norm = normalize_gloss(chosen_gloss)
        chosen_cat = self.pipeline.lexicon_signs.get(chosen_norm, "OBJETO")

        # Atualiza contexto ativo correspondente (ou por índice/glosa)
        for ctx in self.worker.aggregator.active_contexts.values():
            if ctx["context_id"] == cid:
                ctx["last_wallclock_time"] = time.time()
                if isinstance(idx, int) and 0 <= idx < len(ctx["glosses"]):
                    ctx["glosses"][idx] = chosen_norm
                    ctx["categories"][idx] = chosen_cat
                    ctx["signs_detail"][idx]["gloss"] = chosen_norm
                    ctx["signs_detail"][idx]["category"] = chosen_cat
                    ctx["signs_detail"][idx]["needs_suggestion"] = False
                else:
                    for i, g in enumerate(ctx["glosses"]):
                        if g == orig_norm:
                            ctx["glosses"][i] = chosen_norm
                            ctx["categories"][i] = chosen_cat

        # Atualiza frase já fechada correspondente, caso tenha fechado antes da decisão, e regenera no Qwen3
        for sent in self.worker.aggregator.closed_sentences:
            if sent["context_id"] == cid:
                if isinstance(idx, int) and 0 <= idx < len(sent["raw_gloss_sequence"]):
                    sent["raw_gloss_sequence"][idx] = chosen_norm
                    if idx < len(sent.get("signs_detail", [])):
                        sent["signs_detail"][idx]["gloss"] = chosen_norm
                        sent["signs_detail"][idx]["category"] = chosen_cat
                        sent["signs_detail"][idx]["needs_suggestion"] = False
                else:
                    for i, g in enumerate(sent["raw_gloss_sequence"]):
                        if g == orig_norm:
                            sent["raw_gloss_sequence"][i] = chosen_norm
                sent["grammatical_gloss_sequence"], _ = self.pipeline.reorganize_syntax(sent["raw_gloss_sequence"])
                self.worker.aggregator.trigger_qwen_for_closed_sentence(sent)

        target["status"] = "resolved"
        target["chosen_gloss"] = chosen_norm
        log.info(
            "[SUGESTÃO CONFIRMADA] id=%s | '%s' -> '%s' (contexto=%s)",
            suggestion_id, orig_norm, chosen_norm, cid
        )
        return {"status": "OK", "suggestion": target, "replaced": orig_norm, "with": chosen_norm}

    def get_video_path(self) -> Optional[Path]:
        raw = os.environ.get("A6_VIDEO_PATH", "avatar/saida/traj_f9b74625d5.mp4").strip()
        candidates = [raw, "avatar/saida/traj_f9b74625d5.mp4", "avatar/saida/frase.mp4"]
        for cand in candidates:
            if not cand:
                continue
            p = Path(cand)
            if not p.is_absolute():
                p = (BASE_DIR / p).resolve()
            if p.is_file():
                return p
        return None

    def get_video_state(self) -> Dict[str, Any]:
        vp = self.get_video_path()
        video_id = f"{vp.name}-{vp.stat().st_size}" if vp else None
        return {
            "video": video_id,
            "sessao": self.worker.current_session,
        }

    def close_current_sentence_now(self) -> Optional[Dict[str, Any]]:
        for sid in list(self.worker.aggregator.active_contexts.keys()):
            closed = self.worker.aggregator.close_context(sid, close_reason="Fechamento manual pelo usuário / pausa")
            if closed:
                self.worker._salvar_frase_fechada(closed)
                return closed
        return None

    # =========================================================================
    # AÇÃO 3: Captura de Novo Sinal p/ Léxico (`ods.i4.lexicon_capture.command`)
    # =========================================================================
    def capture_new_lexicon_sign(self, sign_label: str, signer_id: str = "signer-01") -> Dict[str, Any]:
        now_epoch = time.time()
        cmd = build_ods_envelope(
            message_type="command",
            schema=TOPIC_I4_CAPTURE_CMD,
            target="I4",
            payload={
                "sign_label": normalize_gloss(sign_label),
                "source_id": "cam0",
                "start_at": datetime_from_epoch(now_epoch),
                "end_at": datetime_from_epoch(now_epoch + 2.5),
                "signer_id": signer_id,
            },
        )
        reply = self.mock_service.handle_i4_capture_command(cmd)
        rec = {"timestamp": time.strftime("%H:%M:%S"), "command": cmd, "reply": reply}
        with self._lock:
            self.capture_history.insert(0, rec)
        return rec

    def get_state(self) -> Dict[str, Any]:
        # Verifica frases ociosas antes de devolver estado (respeitando sugestões pendentes)
        for closed in self.worker.aggregator.flush_idle_contexts(self.worker.get_pending_context_ids()):
            self.worker._salvar_frase_fechada(closed)

        active_list = []
        for sid, ctx in self.worker.aggregator.active_contexts.items():
            reordered, _ = self.pipeline.reorganize_syntax(ctx["glosses"])
            active_list.append({
                "context_id": ctx["context_id"],
                "session_id": sid,
                "raw_glosses": ctx["glosses"],
                "grammatical_order": reordered,
                "portuguese_sentence": ctx.get("last_portuguese_sentence"),
                "facial_markers": ctx["facial_markers"] or ["NEUTRO"],
                "signs_detail": ctx["signs_detail"],
            })

        return {
            "kafka_broker": self.worker.bootstrap,
            "kafka_connected": self.kafka_connected,
            "lexicon_version": self.pipeline.lexicon_version,
            "lexicon_count": len(self.pipeline.valid_glosses),
            "closed_markers": self.pipeline.markers,
            "lexicon_signs": self.pipeline.lexicon_data.get("signs", []),
            "sessao_atual": self.worker.current_session,
            "pending_suggestions": [
                s for s in self.worker.pending_suggestions if s.get("status") == "pending"
            ],
            "active_contexts": active_list,
            "closed_sentences": list(reversed(self.worker.aggregator.closed_sentences[-10:])),
            "recent_i4_events": self.recent_events[:10],
            "synthesis_history": self.synthesis_history[:5],
            "capture_history": self.capture_history[:5],
        }


def datetime_from_epoch(epoch: float) -> str:
    from datetime import datetime, timezone
    dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


# =============================================================================
# FRONT-END HTML/JS EMBUTIDO (ACESSÍVEL, COM AVATAR 3D .GLB + SKELETON + KAFKA)
# =============================================================================
INDEX_HTML = """<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>A6 · Tradutor Bidirecional de LIBRAS & Avatar 3D</title>
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;600&family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <script type="module" src="https://ajax.googleapis.com/ajax/libs/model-viewer/3.5.0/model-viewer.min.js"></script>
  <style>
    :root {
      --bg: #070b14;
      --bg-gradient: radial-gradient(circle at 15% 0%, rgba(56, 189, 248, 0.08), transparent 40%),
                     radial-gradient(circle at 85% 10%, rgba(129, 140, 248, 0.08), transparent 45%);
      --card: rgba(17, 24, 39, 0.88);
      --card-header: rgba(30, 41, 59, 0.45);
      --inset: #0b1120;
      --border: rgba(148, 163, 184, 0.16);
      --border-strong: rgba(148, 163, 184, 0.28);
      --text: #f1f5f9;
      --muted: #94a3b8;
      --primary: #38bdf8;
      --primary-hover: #0ea5e9;
      --accent: #818cf8;
      --ok: #34d399;
      --warn: #fbbf24;
      --danger: #f87171;
      --radius: 16px;
      --radius-sm: 10px;
      --shadow: 0 12px 32px -8px rgba(0, 0, 0, 0.55);
    }

    * {
      box-sizing: border-box;
      margin: 0;
      padding: 0;
    }

    body {
      font-family: 'Plus Jakarta Sans', 'Segoe UI', system-ui, -apple-system, sans-serif;
      background-color: var(--bg);
      background-image: var(--bg-gradient);
      background-attachment: fixed;
      color: var(--text);
      padding: 20px 24px 32px;
      line-height: 1.5;
      min-height: 100vh;
    }

    code, pre, .mono {
      font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
    }

    code {
      background: rgba(56, 189, 248, 0.1);
      color: #7dd3fc;
      padding: 2px 6px;
      border-radius: 6px;
      font-size: 0.82em;
      border: 1px solid rgba(56, 189, 248, 0.18);
    }

    /* Custom Scrollbars */
    ::-webkit-scrollbar { width: 6px; height: 6px; }
    ::-webkit-scrollbar-track { background: transparent; }
    ::-webkit-scrollbar-thumb { background: rgba(148, 163, 184, 0.24); border-radius: 999px; }
    ::-webkit-scrollbar-thumb:hover { background: rgba(148, 163, 184, 0.4); }

    /* Top Header */
    .app-shell {
      max-width: 1520px;
      margin: 0 auto;
    }

    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 16px;
      background: var(--card);
      backdrop-filter: blur(12px);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 16px 22px;
      margin-bottom: 20px;
      box-shadow: var(--shadow);
    }

    .brand {
      display: flex;
      align-items: center;
      gap: 14px;
    }

    .brand-icon {
      width: 44px;
      height: 44px;
      border-radius: 12px;
      background: linear-gradient(135deg, rgba(56, 189, 248, 0.22), rgba(129, 140, 248, 0.22));
      border: 1px solid rgba(56, 189, 248, 0.35);
      display: flex;
      align-items: center;
      justify-content: center;
      font-size: 1.4rem;
      flex-shrink: 0;
    }

    header h1 {
      font-size: 1.2rem;
      font-weight: 800;
      letter-spacing: -0.02em;
      background: linear-gradient(90deg, #f8fafc 0%, #38bdf8 60%, #818cf8 100%);
      -webkit-background-clip: text;
      -webkit-text-fill-color: transparent;
    }

    .brand-sub {
      font-size: 0.83rem;
      color: var(--muted);
      margin-top: 2px;
    }

    .header-badges {
      display: flex;
      gap: 10px;
      align-items: center;
      flex-wrap: wrap;
    }

    .badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 5px 12px;
      border-radius: 999px;
      font-size: 0.76rem;
      font-weight: 600;
      background: rgba(56, 189, 248, 0.12);
      color: var(--primary);
      border: 1px solid rgba(56, 189, 248, 0.3);
      letter-spacing: 0.01em;
    }
    .badge.ok {
      background: rgba(52, 211, 153, 0.12);
      color: var(--ok);
      border-color: rgba(52, 211, 153, 0.35);
    }
    .badge.warn {
      background: rgba(251, 191, 36, 0.12);
      color: var(--warn);
      border-color: rgba(251, 191, 36, 0.35);
    }

    .pulse-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: currentColor;
      display: inline-block;
      animation: pulse 2s infinite;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; transform: scale(1); }
      50% { opacity: 0.45; transform: scale(0.85); }
    }

    /* Main 3-Column Grid */
    .grid {
      display: grid;
      grid-template-columns: 1.08fr 1.12fr 1.05fr;
      gap: 18px;
      align-items: start;
    }
    @media (max-width: 1260px) {
      .grid { grid-template-columns: 1fr 1fr; }
      .card.avatar-col { grid-column: span 2; }
    }
    @media (max-width: 860px) {
      body { padding: 14px; }
      .grid { grid-template-columns: 1fr; }
      .card.avatar-col { grid-column: span 1; }
    }

    .card {
      background: var(--card);
      backdrop-filter: blur(12px);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 18px;
      display: flex;
      flex-direction: column;
      gap: 14px;
      box-shadow: var(--shadow);
    }

    .card-title {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding-bottom: 12px;
      border-bottom: 1px solid var(--border);
    }

    .card-title h2 {
      font-size: 1.02rem;
      font-weight: 700;
      color: var(--text);
      display: flex;
      align-items: center;
      gap: 8px;
      letter-spacing: -0.01em;
    }

    .step-tag {
      font-size: 0.72rem;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      padding: 3px 9px;
      border-radius: 6px;
      background: rgba(129, 140, 248, 0.14);
      color: #a5b4fc;
      border: 1px solid rgba(129, 140, 248, 0.25);
    }

    .section-subtitle {
      font-size: 0.84rem;
      color: var(--muted);
      background: rgba(148, 163, 184, 0.06);
      border-left: 3px solid var(--primary);
      padding: 8px 12px;
      border-radius: 0 8px 8px 0;
    }

    label {
      font-size: 0.82rem;
      font-weight: 600;
      color: var(--muted);
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 6px;
    }

    input[type="text"], select {
      width: 100%;
      padding: 10px 13px;
      border-radius: var(--radius-sm);
      border: 1px solid var(--border-strong);
      background: var(--inset);
      color: var(--text);
      font-family: inherit;
      font-size: 0.92rem;
      transition: border-color 0.2s, box-shadow 0.2s;
      outline: none;
    }

    input[type="text"]:focus, select:focus {
      border-color: var(--primary);
      box-shadow: 0 0 0 3px rgba(56, 189, 248, 0.18);
    }

    /* Range Slider */
    input[type="range"] {
      -webkit-appearance: none;
      appearance: none;
      width: 100%;
      height: 6px;
      background: #1e293b;
      border-radius: 999px;
      outline: none;
      margin-top: 8px;
      cursor: pointer;
    }
    input[type="range"]::-webkit-slider-thumb {
      -webkit-appearance: none;
      appearance: none;
      width: 18px;
      height: 18px;
      border-radius: 50%;
      background: var(--primary);
      border: 2px solid #0f172a;
      box-shadow: 0 0 8px rgba(56, 189, 248, 0.6);
      cursor: pointer;
      transition: transform 0.15s;
    }
    input[type="range"]::-webkit-slider-thumb:hover {
      transform: scale(1.15);
    }

    /* Buttons */
    button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 7px;
      background: linear-gradient(135deg, #38bdf8 0%, #0284c7 100%);
      color: #04101d;
      border: none;
      border-radius: var(--radius-sm);
      padding: 10px 15px;
      font-family: inherit;
      font-weight: 700;
      cursor: pointer;
      transition: transform 0.12s, filter 0.15s, box-shadow 0.15s;
      font-size: 0.86rem;
      box-shadow: 0 4px 12px rgba(56, 189, 248, 0.22);
    }
    button:hover:not(:disabled) {
      filter: brightness(1.08);
      transform: translateY(-1px);
      box-shadow: 0 6px 16px rgba(56, 189, 248, 0.3);
    }
    button:active:not(:disabled) { transform: translateY(0); }
    button:disabled {
      opacity: 0.65;
      cursor: wait;
    }

    button.secondary {
      background: rgba(51, 65, 85, 0.65);
      color: var(--text);
      border: 1px solid var(--border-strong);
      box-shadow: none;
    }
    button.secondary:hover:not(:disabled) {
      background: rgba(71, 85, 105, 0.8);
      box-shadow: 0 2px 8px rgba(0, 0, 0, 0.25);
    }

    button.warn-btn {
      background: linear-gradient(135deg, #fbbf24 0%, #d97706 100%);
      color: #1c1002;
      box-shadow: 0 4px 12px rgba(251, 191, 36, 0.2);
    }

    button.ok-btn {
      background: rgba(16, 185, 129, 0.16);
      color: var(--ok);
      border: 1px solid rgba(52, 211, 153, 0.4);
      box-shadow: none;
    }
    button.ok-btn:hover:not(:disabled) {
      background: rgba(16, 185, 129, 0.26);
    }

    button.replay-btn {
      width: 100%;
      background: rgba(56, 189, 248, 0.12);
      color: var(--primary);
      border: 1px solid rgba(56, 189, 248, 0.35);
      box-shadow: none;
      padding: 9px 14px;
    }
    button.replay-btn:hover:not(:disabled) {
      background: rgba(56, 189, 248, 0.22);
    }

    .row { display: flex; gap: 10px; align-items: center; }
    .control-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
    @media (max-width: 520px) { .control-grid { grid-template-columns: 1fr; } }

    /* Quick Example Chips */
    .quick-examples {
      display: flex;
      align-items: center;
      gap: 6px;
      flex-wrap: wrap;
      margin-top: 8px;
    }
    .quick-label {
      font-size: 0.74rem;
      color: var(--muted);
      font-weight: 600;
    }
    .chip-btn {
      background: rgba(148, 163, 184, 0.08);
      color: #cbd5e1;
      border: 1px solid var(--border);
      padding: 4px 9px;
      border-radius: 999px;
      font-size: 0.74rem;
      font-weight: 500;
      box-shadow: none;
    }
    .chip-btn:hover:not(:disabled) {
      background: rgba(56, 189, 248, 0.14);
      border-color: rgba(56, 189, 248, 0.38);
      color: var(--primary);
      box-shadow: none;
    }

    /* Pills & Boxes */
    .pill-list { display: flex; flex-wrap: wrap; gap: 6px; }
    .pill {
      display: inline-flex;
      align-items: center;
      background: rgba(15, 23, 42, 0.9);
      border: 1px solid var(--border);
      padding: 4px 10px;
      border-radius: 7px;
      font-size: 0.79rem;
      font-family: 'JetBrains Mono', monospace;
      transition: transform 0.12s, border-color 0.15s;
    }
    .pill.gloss {
      background: rgba(56, 189, 248, 0.12);
      border-color: rgba(56, 189, 248, 0.45);
      color: #7dd3fc;
      font-weight: 700;
    }
    .pill.sug {
      background: rgba(251, 191, 36, 0.12);
      border-color: rgba(251, 191, 36, 0.5);
      color: var(--warn);
      cursor: pointer;
    }
    .pill.sug:hover {
      background: rgba(251, 191, 36, 0.22);
      transform: translateY(-1px);
    }
    .pill.marker {
      background: rgba(129, 140, 248, 0.12);
      border-color: rgba(129, 140, 248, 0.45);
      color: #a5b4fc;
    }
    .pill.lex-item {
      cursor: pointer;
    }
    .pill.lex-item:hover {
      border-color: var(--primary);
      color: var(--primary);
    }

    .box {
      background: var(--inset);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 13px 14px;
      font-size: 0.85rem;
    }
    .box-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      font-weight: 700;
      font-size: 0.84rem;
      margin-bottom: 8px;
    }

    .ai-quote {
      margin-top: 8px;
      padding: 10px 12px;
      border-radius: 10px;
      background: linear-gradient(135deg, rgba(16, 185, 129, 0.14), rgba(56, 189, 248, 0.08));
      border: 1px solid rgba(52, 211, 153, 0.35);
      color: #ecfdf5;
      font-size: 0.92rem;
    }
    .ai-quote-label {
      font-size: 0.72rem;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--ok);
      font-weight: 700;
      display: block;
      margin-bottom: 2px;
    }

    .divider {
      height: 1px;
      background: var(--border);
      margin: 6px 0;
      border: none;
    }

    /* 3D Viewer & Canvas */
    .stage-3d {
      position: relative;
      border-radius: 14px;
      overflow: hidden;
      border: 1px solid var(--border-strong);
      background: radial-gradient(circle at 50% 35%, #1e293b 0%, #070b14 85%);
    }

    model-viewer {
      width: 100%;
      height: 310px;
      background: transparent;
      display: block;
    }

    canvas#trajCanvas {
      width: 100%;
      height: 190px;
      background-color: #050811;
      background-image:
        linear-gradient(rgba(56, 189, 248, 0.05) 1px, transparent 1px),
        linear-gradient(90deg, rgba(56, 189, 248, 0.05) 1px, transparent 1px);
      background-size: 24px 24px;
      border-radius: 10px;
      border: 1px solid var(--border);
      display: block;
    }

    .canvas-legend {
      display: flex;
      gap: 12px;
      font-size: 0.74rem;
      color: var(--muted);
      margin-top: 6px;
    }
    .legend-dot {
      display: inline-flex;
      align-items: center;
      gap: 5px;
    }
    .legend-dot span {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      display: inline-block;
    }

    .sub-section-title {
      font-size: 0.88rem;
      font-weight: 700;
      color: var(--text);
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding-top: 6px;
    }

    .sim-grid {
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 8px;
      margin-top: 8px;
    }
    @media (max-width: 520px) { .sim-grid { grid-template-columns: 1fr; } }
    .sim-grid button {
      font-size: 0.8rem;
      padding: 8px 10px;
      justify-content: flex-start;
    }
    .sim-grid button.full-span {
      grid-column: 1 / -1;
      justify-content: center;
    }

    .closed-scroll {
      max-height: 250px;
      overflow-y: auto;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .closed-item {
      background: rgba(30, 41, 59, 0.35);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 10px 12px;
    }

    /* Player de Vídeo Sincronizado (Jetson / Pseudo-P6) */
    .video-sync-box {
      background: var(--inset);
      border: 1px solid rgba(56, 189, 248, 0.25);
      border-radius: 12px;
      padding: 12px;
      transition: border-color 0.2s, box-shadow 0.2s;
    }
    .video-sync-box.paused-state {
      border-color: rgba(251, 191, 36, 0.85);
      box-shadow: 0 0 0 2px rgba(251, 191, 36, 0.22);
    }
    .video-stage-wrap {
      position: relative;
      border-radius: 10px;
      overflow: hidden;
    }
    .video-paused-banner {
      position: absolute;
      top: 10px;
      left: 10px;
      right: 10px;
      background: rgba(217, 119, 6, 0.92);
      color: #fff;
      font-size: 0.78rem;
      font-weight: 800;
      padding: 6px 10px;
      border-radius: 8px;
      text-align: center;
      display: none;
      z-index: 5;
      box-shadow: 0 4px 12px rgba(0, 0, 0, 0.45);
    }
    .video-sync-box.paused-state .video-paused-banner {
      display: block;
    }
    video#jetsonVideo {
      width: 100%;
      max-height: 220px;
      border-radius: 10px;
      background: #030712;
      border: 1px solid var(--border);
      display: block;
      object-fit: contain;
    }

    /* Modal / Card em Destaque de Sugestão Humana */
    .suggestion-modal-backdrop {
      position: fixed;
      inset: 0;
      background: rgba(3, 7, 18, 0.48);
      backdrop-filter: blur(2px);
      display: none;
      align-items: flex-end;
      justify-content: center;
      z-index: 9999;
      padding: 24px 16px;
    }
    .suggestion-modal-backdrop.open {
      display: flex;
    }
    .suggestion-modal {
      width: 100%;
      max-width: 480px;
      background: #0f172a;
      border: 1px solid rgba(251, 191, 36, 0.55);
      border-radius: 16px;
      padding: 20px;
      box-shadow: 0 24px 48px rgba(0, 0, 0, 0.75);
      display: flex;
      flex-direction: column;
      gap: 14px;
    }
    .suggestion-options {
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .suggestion-choice-btn {
      width: 100%;
      justify-content: space-between;
      padding: 11px 14px;
      background: rgba(56, 189, 248, 0.14);
      color: var(--text);
      border: 1px solid rgba(56, 189, 248, 0.4);
      box-shadow: none;
    }
    .suggestion-choice-btn:hover {
      background: rgba(56, 189, 248, 0.28);
    }
  </style>
</head>
<body>
  <div class="app-shell">
    <header>
      <div class="brand">
        <div class="brand-icon" aria-hidden="true">🤟</div>
        <div>
          <h1>A6 · Tradutor Bidirecional de LIBRAS &amp; Avatar 3D</h1>
          <div class="brand-sub">
            Orquestração em tempo real via Kafka com <b>I4</b> (Visão) e <b>S6</b> (Síntese de Avatar) + Qwen3 4B
          </div>
        </div>
      </div>
      <div class="header-badges">
        <span id="kafkaBadge" class="badge"><span class="pulse-dot"></span> Kafka: verificando...</span>
        <span id="lexiconBadge" class="badge ok">LEXICON: 100 sinais</span>
      </div>
    </header>

    <div class="grid">
      <!-- COLUNA 1: PORTUGUÊS -> LIBRAS (A6 -> S6) -->
      <section class="card">
        <div class="card-title">
          <h2><span>💬</span> 1. Português ➔ LIBRAS</h2>
          <span class="step-tag">Saída p/ Avatar S6</span>
        </div>

        <div>
          <label for="ptInput">
            <span>Frase em Português (ou glosas para validar)</span>
          </label>
          <input
            type="text"
            id="ptInput"
            placeholder="Ex: Amanhã o estudante desejar estudar no colégio?"
            value="Amanhã o estudante desejar estudar no colégio?"
            onkeydown="if(event.key==='Enter') translatePtToLibras();"
          />
          <div class="quick-examples">
            <span class="quick-label">Exemplos:</span>
            <button type="button" class="chip-btn" onclick="useQuickPhrase('Amanhã o estudante desejar estudar no colégio?')">Estudante / Colégio</button>
            <button type="button" class="chip-btn" onclick="useQuickPhrase('O aluno deseja ir ao banco amanhã?')">Ir ao Banco</button>
            <button type="button" class="chip-btn" onclick="useQuickPhrase('Ontem professor ajudar amigo')">Ontem Professor</button>
          </div>
        </div>

        <div class="control-grid">
          <div class="box" style="padding:10px 12px;">
            <label for="speedInput">
              <span>Velocidade</span>
              <b id="speedVal" style="color:var(--primary);">1.0x</b>
            </label>
            <input
              type="range"
              id="speedInput"
              min="0.5"
              max="2.0"
              step="0.1"
              value="1.0"
              oninput="document.getElementById('speedVal').innerText = this.value + 'x'; applySpeedToViewer(this.value);"
            />
          </div>
          <div class="box" style="padding:10px 12px;">
            <label for="markerSelect"><span>Expressão Facial</span></label>
            <select id="markerSelect">
              <option value="AUTO">Automático pela Frase</option>
              <option value="INTERROGATIVA_SN">INTERROGATIVA_SN</option>
              <option value="INTERROGATIVA_QU">INTERROGATIVA_QU</option>
              <option value="NEGACAO">NEGACAO</option>
              <option value="AFIRMACAO">AFIRMACAO</option>
              <option value="INTENSIDADE">INTENSIDADE</option>
              <option value="NEUTRO">NEUTRO</option>
            </select>
          </div>
        </div>

        <div class="row">
          <button id="translateBtn" onclick="translatePtToLibras()" style="flex:2;">
            🚀 Traduzir e Animar Avatar
          </button>
          <button
            class="secondary"
            onclick="testUnknownSignFallback()"
            title="Envia palavra fora do léxico sem substituir antes para testar unknown_signs do S6"
          >
            Testar Fallback
          </button>
        </div>

        <div id="s6ResultBox" class="box">
          <div style="color:var(--muted); text-align:center; padding:8px 0;">
            Digite uma frase acima e clique em <b>Traduzir e Animar Avatar</b> para validar no léxico e sintetizar no S6.
          </div>
        </div>

        <hr class="divider" />

        <div class="sub-section-title">
          <span>🎥 Autoria de Léxico (Captura I4)</span>
          <code>ods.i4.lexicon_capture</code>
        </div>
        <div class="row">
          <input type="text" id="captureInput" placeholder="Nova glosa (ex: PROFESSOR)" value="PROFESSOR" />
          <button class="secondary" onclick="captureSignI4()" style="white-space:nowrap;">🎥 Capturar</button>
        </div>
        <div id="captureBox" class="box" style="display:none;"></div>
      </section>

      <!-- COLUNA 2: LIBRAS -> PORTUGUÊS (I4 -> A6 EM TEMPO REAL) -->
      <section class="card">
        <div class="card-title">
          <h2><span>👁️</span> 2. LIBRAS ➔ Português</h2>
          <span class="step-tag">Entrada I4 · Tempo Real</span>
        </div>

        <div class="section-subtitle">
          Sinais com pausa &lt; 3.0s permanecem na <b>mesma frase</b>. Pausas &ge; 3.0s encerram a frase atual e iniciam um <b>novo contexto</b>.
        </div>

        <div id="videoSyncBox" class="video-sync-box">
          <div class="box-header" style="margin-bottom:8px;">
            <span>🎬 Vídeo da Câmera em Loop Sincronizado</span>
            <span id="videoSyncBadge" class="badge">Aguardando sessão</span>
          </div>
          <div class="video-stage-wrap">
            <div class="video-paused-banner">⏸️ VÍDEO CONGELADO — AGUARDANDO SUA ESCOLHA ABAIXO</div>
            <video id="jetsonVideo" autoplay muted loop playsinline></video>
          </div>
          <div style="display:flex; justify-content:space-between; align-items:center; margin-top:6px; font-size:0.75rem; color:var(--muted); gap:8px; flex-wrap:wrap;">
            <span id="videoSessionInfo">Sincronização automática via <code>ods.session.started</code> (atraso: 3s).</span>
            <code id="videoTimecode">▶ 0.0s / 0.0s</code>
          </div>
        </div>

        <div class="box">
          <div class="box-header" style="margin-bottom:2px;">
            <span>Simular Sinais de Visão (I4)</span>
            <code>ods.i4.sign</code>
          </div>
          <div class="sim-grid">
            <button class="secondary" onclick="sendI4Sign('ALUNO', 0.92, [], 'NEUTRO', 0.4)">
              ➕ 'ALUNO' <span style="opacity:0.65;font-size:0.74rem;margin-left:auto;">92%</span>
            </button>
            <button class="secondary" onclick="sendI4Sign('ESTUDAR', 0.89, [], 'NEUTRO', 0.4)">
              ➕ 'ESTUDAR' <span style="opacity:0.65;font-size:0.74rem;margin-left:auto;">89%</span>
            </button>
            <button class="warn-btn full-span" onclick="sendI4Sign('ONTEM', 0.56, [{sign:'HOJE',confidence:0.35},{sign:'AMANHA',confidence:0.09}], 'NEUTRO', 0.4)">
              ⚠️ + 'ONTEM' (Baixa Conf. 56% ➔ Sugere 'HOJE')
            </button>
            <button onclick="sendI4Sign('VOCE', 0.94, [], 'INTERROGATIVA_SN', 5.0)">
              ⏸️ Pausa 5s + 'VOCE'
            </button>
            <button class="ok-btn" onclick="closeSentenceNow()">
              ✅ Fechar Frase Agora
            </button>
          </div>
        </div>

        <div class="box" style="border-color: rgba(56, 189, 248, 0.25);">
          <div class="box-header" style="color:var(--primary);">
            <span>🟢 Frase Ativa (Contexto Aberto)</span>
            <span class="pulse-dot" style="color:var(--ok);"></span>
          </div>
          <div id="activeContextBox">Nenhum sinal em aberto no momento.</div>
        </div>

        <div class="box">
          <div class="box-header" style="color:var(--ok);">
            <span>📚 Histórico de Frases Fechadas</span>
            <code>FRASE_FECHADA_*.json</code>
          </div>
          <div id="closedSentencesBox" class="closed-scroll">Nenhuma frase fechada ainda.</div>
        </div>
      </section>

      <!-- COLUNA 3: AVATAR 3D & TRAJETÓRIA S6 -->
      <section class="card avatar-col">
        <div class="card-title">
          <h2><span>🤖</span> 3. Avatar 3D &amp; Trajetória</h2>
          <select id="glbSelect" onchange="changeGlbModel(this.value)" style="width:auto; max-width:210px; padding:6px 10px; font-size:0.8rem;">
            <option value="/avatar/saida/aluno_corrigido.glb">aluno_corrigido.glb (Animado)</option>
            <option value="/avatar/ybot.glb">ybot.glb (Base)</option>
          </select>
        </div>

        <div class="stage-3d">
          <model-viewer
            id="avatarViewer"
            src="/avatar/saida/aluno_corrigido.glb"
            animation-name="ArmatureAction"
            camera-controls
            autoplay
            shadow-intensity="1"
            ar>
          </model-viewer>
        </div>

        <button type="button" class="replay-btn" onclick="replayAvatar()">
          🔄 Replay da Animação (Tocar Novamente)
        </button>

        <div class="box">
          <div class="box-header">
            <span>📡 Telemetria da Trajetória 2D</span>
            <span id="trajStatus" class="badge">Pronto</span>
          </div>
          <canvas id="trajCanvas" width="420" height="190"></canvas>
          <div class="canvas-legend">
            <div class="legend-dot"><span style="background:#38bdf8;"></span> Corpo</div>
            <div class="legend-dot"><span style="background:#34d399;"></span> Mão Direita</div>
            <div class="legend-dot"><span style="background:#fbbf24;"></span> Mão Esquerda</div>
          </div>
        </div>

        <div class="box">
          <div class="box-header">
            <span>📖 Léxico Oficial A6 (100 Sinais)</span>
          </div>
          <input
            type="text"
            id="lexiconFilter"
            placeholder="Filtrar sinais (clique no sinal para inserir na frase)..."
            oninput="filterLexicon(this.value)"
            style="padding:7px 10px; font-size:0.8rem; margin-bottom:8px;"
          />
          <div id="lexiconPills" class="pill-list" style="max-height:118px; overflow-y:auto;"></div>
        </div>
      </section>
    </div>
  </div>

  <!-- MODAL DE SUGESTÃO HUMANA (PAUSA AUTOMÁTICA DO VÍDEO) -->
  <div id="suggestionModal" class="suggestion-modal-backdrop" role="dialog" aria-modal="true">
    <div class="suggestion-modal">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px;">
        <h3 style="color:var(--warn); font-size:1.05rem;">⚠️ Confirmação de Sinal Necessária</h3>
        <span id="modalConfBadge" class="badge warn">Baixa Confiança</span>
      </div>
      <div id="modalDesc" style="font-size:0.88rem; color:var(--text);"></div>
      <div id="modalOptions" class="suggestion-options"></div>
      <div class="row" style="justify-content:flex-end; margin-top:4px;">
        <button id="modalKeepBtn" type="button" class="secondary" style="flex:1;">Manter Original</button>
        <button id="modalIgnoreBtn" type="button" class="secondary" style="flex:1;">Ignorar e Continuar</button>
      </div>
    </div>
  </div>

  <script>
    let currentTrajFrames = [];
    let currentTrajIndex = 0;
    let currentSpeedFactor = 1.0;

    // Estado de sincronismo do vídeo Pseudo-P6 e pausa para decisão humana
    const ATRASO_S = 3;
    let aguardandoEscolha = false;
    let sessaoAtual = null;
    let currentVideoId = null;
    let activeSuggestionId = null;
    const handledSuggestionIds = new Set();

    async function pollVideoEstado() {
      try {
        const res = await fetch('/video/estado');
        const data = await res.json();
        const video = document.getElementById('jetsonVideo');
        const badge = document.getElementById('videoSyncBadge');
        const info = document.getElementById('videoSessionInfo');

        if (data.video && data.video !== currentVideoId) {
          currentVideoId = data.video;
          if (video) {
            video.src = `/video/arquivo?v=${encodeURIComponent(data.video)}`;
          }
        }

        sessaoAtual = data.sessao || null;

        if (badge) {
          if (aguardandoEscolha) {
            badge.innerText = '⏸️ Pausado (Decisão)';
            badge.className = 'badge warn';
          } else if (sessaoAtual && sessaoAtual.published_at) {
            badge.innerText = `🟢 Sincronizado (${sessaoAtual.session_id})`;
            badge.className = 'badge ok';
          } else {
            badge.innerText = 'Loop local (sem sessão)';
            badge.className = 'badge';
          }
        }
        if (info && sessaoAtual && sessaoAtual.published_at) {
          info.innerHTML = `Sessão ativa: <code>${sessaoAtual.session_id}</code> | Início: <code>${sessaoAtual.started_at || sessaoAtual.published_at}</code>`;
        }
      } catch (e) {}
    }

    function openSuggestionModal(sug) {
      if (!sug || activeSuggestionId === sug.id) return;
      activeSuggestionId = sug.id;
      aguardandoEscolha = true;

      const video = document.getElementById('jetsonVideo');
      if (video && !video.paused) {
        video.pause();
      }
      const vbox = document.getElementById('videoSyncBox');
      if (vbox) vbox.classList.add('paused-state');
      const tc = document.getElementById('videoTimecode');
      if (tc && video) {
        tc.innerText = `⏸ PAUSADO em ${(video.currentTime || 0).toFixed(1)}s / ${(video.duration || 0).toFixed(1)}s`;
      }
      const badge = document.getElementById('videoSyncBadge');
      if (badge) {
        badge.innerText = '⏸️ Pausado (Decisão)';
        badge.className = 'badge warn';
      }

      const confPct = Math.round((sug.confidence || 0) * 100);
      const confBadge = document.getElementById('modalConfBadge');
      if (confBadge) {
        confBadge.innerText = !sug.in_lexicon ? 'Fora do Léxico' : `Confiança ${confPct}%`;
      }

      const desc = document.getElementById('modalDesc');
      if (desc) {
        desc.innerHTML = `O sinal <span class="pill" style="border-color:var(--danger);color:var(--danger);">${sug.original_gloss}</span> foi detectado no contexto <code>${sug.context_id}</code> com confiança de <b>${confPct}%</b>. Escolha a glosa correta para continuar:`;
      }

      const optsBox = document.getElementById('modalOptions');
      if (optsBox) {
        const alts = sug.alternatives || [];
        if (alts.length === 0) {
          optsBox.innerHTML = '<div style="color:var(--muted);font-size:0.84rem;">Nenhuma alternativa sugerida disponível.</div>';
        } else {
          optsBox.innerHTML = alts.map(a => {
            const pct = Math.round((a.confidence || 0) * 100);
            const srcLabel = a.source ? ` · ${a.source}` : '';
            return `
              <button type="button" class="suggestion-choice-btn" onclick="chooseSuggestion('${sug.id}', '${a.gloss}', 'choose')">
                <span>👉 Substituir por <b>${a.gloss}</b></span>
                <span class="badge ok">${pct}%${srcLabel}</span>
              </button>
            `;
          }).join('');
        }
      }

      const keepBtn = document.getElementById('modalKeepBtn');
      const ignoreBtn = document.getElementById('modalIgnoreBtn');
      if (keepBtn) {
        keepBtn.innerText = `Manter '${sug.original_gloss}'`;
        keepBtn.onclick = () => chooseSuggestion(sug.id, sug.original_gloss, 'keep');
      }
      if (ignoreBtn) {
        ignoreBtn.onclick = () => chooseSuggestion(sug.id, null, 'ignore');
      }

      const modal = document.getElementById('suggestionModal');
      if (modal) modal.classList.add('open');
    }

    async function chooseSuggestion(suggestionId, chosenGloss, action) {
      try {
        await fetch(`/sugestoes/${encodeURIComponent(suggestionId)}/escolher`, {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({ chosen_gloss: chosenGloss, action: action || 'choose' })
        });
      } catch (e) {}

      handledSuggestionIds.add(suggestionId);
      activeSuggestionId = null;
      aguardandoEscolha = false;

      const modal = document.getElementById('suggestionModal');
      if (modal) modal.classList.remove('open');

      const vbox = document.getElementById('videoSyncBox');
      if (vbox) vbox.classList.remove('paused-state');

      const video = document.getElementById('jetsonVideo');
      if (video) {
        video.play().catch(() => {});
      }
      pollVideoEstado();
      fetchState();
    }

    function useQuickPhrase(phrase) {
      const inp = document.getElementById('ptInput');
      if (inp) {
        inp.value = phrase;
        inp.focus();
      }
    }

    function appendGlossToInput(gloss) {
      const inp = document.getElementById('ptInput');
      if (!inp) return;
      const cur = inp.value.trim();
      inp.value = cur ? `${cur} ${gloss}` : gloss;
      inp.focus();
    }

    function filterLexicon(query) {
      const q = (query || '').trim().toUpperCase();
      const pills = document.querySelectorAll('#lexiconPills .pill');
      pills.forEach(p => {
        const text = (p.innerText || '').toUpperCase();
        p.style.display = (!q || text.includes(q)) ? 'inline-flex' : 'none';
      });
    }

    function applySpeedToViewer(speed) {
      currentSpeedFactor = parseFloat(speed) || 1.0;
      const viewer = document.getElementById('avatarViewer');
      if (viewer) viewer.timeScale = currentSpeedFactor;
    }

    function replayAvatar() {
      const viewer = document.getElementById('avatarViewer');
      if (viewer) {
        viewer.currentTime = 0;
        try {
          viewer.animationName = 'ArmatureAction';
          viewer.play({ repetitions: 1 });
        } catch (e) {
          viewer.play();
        }
      }
    }

    function changeGlbModel(src) {
      const viewer = document.getElementById('avatarViewer');
      if (viewer) {
        viewer.src = src;
        viewer.currentTime = 0;
        try {
          viewer.play({ repetitions: 1 });
        } catch (e) {
          viewer.play();
        }
      }
    }

    // Configura o model-viewer e o player de vídeo sincronizado (Pseudo-P6)
    window.addEventListener('DOMContentLoaded', () => {
      const v = document.getElementById('avatarViewer');
      if (v) {
        v.addEventListener('load', () => {
          try {
            const anims = v.availableAnimations || [];
            if (anims.includes('ArmatureAction')) {
              v.animationName = 'ArmatureAction';
            } else if (anims.length > 0) {
              v.animationName = anims[0];
            }
            v.currentTime = 0;
            v.play({ repetitions: 1 });
          } catch (e) {
            try { v.play(); } catch (_) {}
          }
        });
      }

      const video = document.getElementById('jetsonVideo');
      if (video) {
        video.addEventListener('timeupdate', () => {
          const tc = document.getElementById('videoTimecode');
          if (tc) {
            const stIcon = video.paused ? '⏸ PAUSADO em' : '▶';
            tc.innerText = `${stIcon} ${(video.currentTime || 0).toFixed(1)}s / ${(video.duration || 0).toFixed(1)}s`;
          }
          if (aguardandoEscolha) return;
          if (!sessaoAtual || !sessaoAtual.published_at || !video.duration || Number.isNaN(video.duration)) return;
          const pubMs = Date.parse(sessaoAtual.published_at);
          if (Number.isNaN(pubMs)) return;
          const esperado = (((Date.now() - pubMs) / 1000 - ATRASO_S) % video.duration + video.duration) % video.duration;
          if (!Number.isNaN(esperado) && Math.abs(video.currentTime - esperado) > 1) {
            video.currentTime = esperado;
          }
        });
      }
    });

    async function fetchState() {
      try {
        const res = await fetch('/api/state');
        const data = await res.json();

        const kb = document.getElementById('kafkaBadge');
        kb.innerHTML = `<span class="pulse-dot"></span> Kafka (${data.kafka_broker}): ` + (data.kafka_connected ? 'Conectado' : 'Local/Mock');
        kb.className = 'badge ' + (data.kafka_connected ? 'ok' : 'warn');

        document.getElementById('lexiconBadge').innerText = `${data.lexicon_version} (${data.lexicon_count} sinais)`;

        // Renderiza LEXICON na primeira vez
        const lexContainer = document.getElementById('lexiconPills');
        if (lexContainer.children.length === 0 && data.lexicon_signs) {
          lexContainer.innerHTML = data.lexicon_signs.map(s =>
            `<span class="pill lex-item" title="${s.category}: ${s.sequence_ref} (clique para adicionar)" onclick="appendGlossToInput('${s.gloss}')">${s.gloss}</span>`
          ).join('');
        }

        // Contexto ativo
        const actBox = document.getElementById('activeContextBox');
        if (!data.active_contexts || data.active_contexts.length === 0) {
          actBox.innerHTML = '<span style="color:var(--muted);">Aguardando sinais de I4... (ou frase anterior já foi fechada por pausa)</span>';
        } else {
          actBox.innerHTML = data.active_contexts.map(ctx => {
            const detailsHtml = ctx.signs_detail.map(sd => {
              if (sd.needs_suggestion && sd.alternatives && sd.alternatives.length > 0) {
                const btns = sd.alternatives.map(a =>
                  `<span class="pill sug" onclick="acceptSuggestion('${sd.gloss}', '${a.gloss}')" title="Clique para substituir por esta sugestão">👉 Sugestão: ${a.gloss} (${Math.round(a.confidence*100)}%)</span>`
                ).join(' ');
                return `<div style="margin-top:6px;"><span class="pill" style="border-color:var(--danger);color:var(--danger);">${sd.gloss} (conf ${sd.confidence})</span> ${btns}</div>`;
              }
              return `<span class="pill gloss">${sd.gloss} (${sd.confidence})</span>`;
            }).join(' ');

            return `
              <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:6px;">
                <div><b>Contexto:</b> <span class="badge">${ctx.context_id}</span></div>
                <div><b>Marcadores:</b> <span class="pill marker">${ctx.facial_markers.join(', ')}</span></div>
              </div>
              <div style="margin-top:8px;"><b>Sinais recebidos:</b><div class="pill-list" style="margin-top:4px;">${detailsHtml}</div></div>
              <div style="margin-top:8px;"><b>Ordem Gramatical [T+S+O+V]:</b> <span class="pill gloss">${ctx.grammatical_order.join(' ➔ ')}</span></div>
              <div style="margin-top:8px; font-size:0.78rem; color:var(--muted);">⏳ Aguardando fechamento da frase para gerar tradução completa com Qwen3 4B...</div>
            `;
          }).join('<hr class="divider"/>');
        }

        // Frases fechadas
        const closedBox = document.getElementById('closedSentencesBox');
        if (!data.closed_sentences || data.closed_sentences.length === 0) {
          closedBox.innerHTML = '<span style="color:var(--muted);">Nenhuma frase fechada ainda.</span>';
        } else {
          closedBox.innerHTML = data.closed_sentences.map(c => {
            let qwenHtml = '';
            if (c.portuguese_sentence) {
              qwenHtml = `<div class="ai-quote" style="margin-top:6px;padding:7px 10px;font-size:0.86rem;"><span class="ai-quote-label">Frase Completa · Qwen3 4B</span>“${c.portuguese_sentence}”</div>`;
            } else if (c.qwen_status === 'GERANDO' || c.qwen_status === 'PENDENTE') {
              qwenHtml = `<div style="margin-top:6px;font-size:0.8rem;color:var(--primary);">⏳ Gerando frase completa no Qwen3 4B...</div>`;
            } else if (c.qwen_status === 'ERRO' && c.qwen_error) {
              qwenHtml = `<div style="margin-top:6px;font-size:0.78rem;color:var(--danger);">⚠️ Falha Qwen3: ${c.qwen_error}</div>`;
            }
            return `
              <div class="closed-item">
                <div style="display:flex; justify-content:space-between; align-items:center; gap:6px; flex-wrap:wrap;">
                  <span class="badge ok">${c.context_id}</span>
                  <span style="font-size:0.75rem;color:var(--muted);">${c.close_reason}</span>
                </div>
                <div style="margin-top:6px;"><b>Recebido:</b> <code>${c.raw_gloss_sequence.join(' ')}</code> ➔ <b>Libras:</b> <span class="pill gloss">${c.grammatical_gloss_sequence.join(' ')}</span></div>
                ${c.had_low_confidence_replacements ? `<div style="margin-top:4px;color:var(--warn);font-size:0.8rem;">💡 <b>Sugestão disponível:</b> <code>${c.suggested_corrected_sentence.join(' ')}</code></div>` : ''}
                ${qwenHtml}
                <div style="font-size:0.76rem; color:var(--accent); margin-top:5px;">Marcadores Faciais: ${c.facial_markers.join(', ')}</div>
              </div>
            `;
          }).join('');
        }

        // Verifica se há sugestão pendente para pausar o vídeo e pedir decisão humana
        const pendingList = data.pending_suggestions || [];
        const nextPending = pendingList.find(s => !handledSuggestionIds.has(s.id));
        if (nextPending && !aguardandoEscolha) {
          openSuggestionModal(nextPending);
        }
      } catch (e) {}
    }

    async function translatePtToLibras() {
      const text = document.getElementById('ptInput').value;
      const speed = parseFloat(document.getElementById('speedInput').value) || 1.0;
      const marker = document.getElementById('markerSelect').value;
      const btn = document.getElementById('translateBtn');
      if (btn) {
        btn.disabled = true;
        btn.innerText = "⏳ Sintetizando no S6 & Gerando Avatar 3D...";
      }

      try {
        const res = await fetch('/api/translate', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({text, speed_factor: speed, explicit_marker: marker})
        });
        const data = await res.json();
        renderS6Result(data);
      } finally {
        if (btn) {
          btn.disabled = false;
          btn.innerText = "🚀 Traduzir e Animar Avatar";
        }
      }
    }

    async function testUnknownSignFallback() {
      const speed = parseFloat(document.getElementById('speedInput').value) || 1.0;
      const res = await fetch('/api/translate', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({
          text: 'ALUNO ESTUDANTE_FORA_DO_LEXICO ESTUDAR',
          speed_factor: speed,
          force_raw_glosses: ['ALUNO', 'ESTUDANTE', 'ESTUDAR']
        })
      });
      const data = await res.json();
      renderS6Result(data);
    }

    function renderS6Result(data) {
      const prep = data.preparation;
      const rpl = data.s6_reply_payload;
      const ev = data.s6_reply_evaluation;

      let corrHtml = '<span style="color:var(--ok); font-weight:600;">✅ Todas as palavras pertencem ao LEXICON oficial de 100 sinais.</span>';
      if (prep.pre_validation.word_corrections && prep.pre_validation.word_corrections.length > 0) {
        corrHtml = prep.pre_validation.word_corrections.map(w => {
          const alts = w.suggestions.map(s => `${s.gloss} (${Math.round(s.score*100)}%)`).join(', ');
          return `<div style="margin-bottom:4px;">💡 <b>Pré-Validação em A6:</b> <code>"${w.original_word}"</code> fora do léxico ➔ substituída por <span class="pill gloss">${w.applied_gloss}</span> <small style="color:var(--muted);">(opções: ${alts})</small></div>`;
        }).join('');
      }

      let unkHtml = '';
      if (ev.has_unknown_signs) {
        const items = Object.entries(ev.suggestions_for_unknown_signs).map(([u, sugs]) =>
          `<div>⚠️ <b>Fallback <code>unknown_signs</code> na Reply de S6:</b> <code>"${u}"</code> ➔ Sugestões: ${sugs.map(s => `<span class="pill sug" onclick="document.getElementById('ptInput').value='${s.gloss}';translatePtToLibras();">${s.gloss}</span>`).join(' ')}</div>`
        ).join('');
        unkHtml = `<div style="margin-top:8px;">${items}</div>`;
      }

      document.getElementById('s6ResultBox').innerHTML = `
        ${corrHtml}
        <div style="margin-top:8px;"><b>Ordem Gramatical (S6):</b> <span class="pill gloss">${prep.s6_command_payload.glosses.join(' ➔ ')}</span></div>
        <div style="margin-top:6px; display:flex; gap:8px; flex-wrap:wrap; align-items:center;">
          <span><b>Marcador:</b> <span class="pill marker">${prep.grammar.facial_marker_applied}</span></span>
          <span><b>Velocidade:</b> <code>${prep.s6_command_payload.speed_factor}x</code></span>
        </div>
        <hr class="divider" style="margin:10px 0;" />
        <div style="display:flex; justify-content:space-between; flex-wrap:wrap; gap:6px; align-items:center;">
          <span><b>Reply S6:</b> <span class="badge ok">${rpl.status}</span></span>
          <span style="color:var(--muted); font-size:0.8rem;">Duração: <b>${rpl.duration_ms} ms</b> (${rpl.fps} FPS)</span>
        </div>
        <div style="margin-top:4px; font-size:0.8rem; color:var(--muted);"><b>Trajetória:</b> <code>${rpl.trajectory_ref}</code></div>
        ${unkHtml}
      `;

      if (data.trajectory_preview_frames && data.trajectory_preview_frames.length > 0) {
        currentTrajFrames = data.trajectory_preview_frames;
        currentTrajIndex = 0;
        document.getElementById('trajStatus').innerText = `Reproduzindo ${currentTrajFrames.length} frames (${rpl.fps} FPS)`;
      }

      // Atualiza o model-viewer com o novo .glb retornado pelo servidor
      if (data.glb_url) {
        const viewer = document.getElementById('avatarViewer');
        const glbSelect = document.getElementById('glbSelect');
        const glosses = (prep.s6_command_payload && prep.s6_command_payload.glosses) ? prep.s6_command_payload.glosses.join(' ') : 'Frase';

        if (glbSelect) {
          const itemText = `Trajetória: ${glosses} (${data.trajectory_filename || 'recente'})`;
          let opt = Array.from(glbSelect.options).find(o => o.value === data.glb_url);
          if (!opt) {
            opt = document.createElement('option');
            opt.value = data.glb_url;
            opt.innerText = itemText;
            glbSelect.insertBefore(opt, glbSelect.firstChild);
          }
          glbSelect.value = data.glb_url;
        }

        if (viewer) {
          viewer.src = data.glb_url;
          viewer.currentTime = 0;
          try {
            viewer.play({ repetitions: 1 });
          } catch (e) {
            viewer.play();
          }
        }
      }
    }

    async function sendI4Sign(sign, confidence, alternatives, facial_marker, gap_seconds) {
      await fetch('/api/i4_sign', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({sign, confidence, alternatives, facial_marker, gap_seconds})
      });
      fetchState();
    }

    async function acceptSuggestion(original_gloss, chosen_gloss) {
      await fetch('/api/accept_suggestion', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({original_gloss, chosen_gloss})
      });
      fetchState();
    }

    async function closeSentenceNow() {
      await fetch('/api/close_sentence', {method: 'POST'});
      fetchState();
    }

    async function captureSignI4() {
      const sign_label = document.getElementById('captureInput').value || 'PROFESSOR';
      const res = await fetch('/api/capture_sign', {
        method: 'POST',
        headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({sign_label})
      });
      const data = await res.json();
      const box = document.getElementById('captureBox');
      box.style.display = 'block';
      box.innerHTML = `✅ <b>Reply de I4 (<code>ods.i4.lexicon_capture.reply</code>):</b> Sinal <b>${data.reply.sign_label}</b> gravado em <code>${data.reply.sequence_ref}</code> (${data.reply.frame_count} frames).`;
    }

    // Desenha os keypoints da trajetória recebida de S6 no Canvas 2D
    function drawTrajectoryLoop() {
      const canvas = document.getElementById('trajCanvas');
      if (canvas && currentTrajFrames.length > 0) {
        const ctx = canvas.getContext('2d');
        ctx.clearRect(0, 0, canvas.width, canvas.height);
        const frame = currentTrajFrames[Math.floor(currentTrajIndex) % currentTrajFrames.length];

        // Centralização e escala de coordenadas:
        // Formato S6 canônico: origem no centro dos ombros, unidade ~ largura dos ombros
        // Formato legado de imagem: 0.0 a 1.0
        const isS6Format = Array.isArray(frame.body) && (frame.left_hand !== undefined || frame.right_hand !== undefined);

        if (isS6Format) {
          const cx = canvas.width / 2;
          const cy = canvas.height * 0.45;
          const scale = canvas.height * 0.35;

          // 1. Corpo / Pose (33 MediaPipe landmarks [x, y, z, vis])
          ctx.fillStyle = '#38bdf8';
          (frame.body || []).forEach(pt => {
            if (Array.isArray(pt) && pt.length >= 2) {
              const px = cx + pt[0] * scale;
              const py = cy + pt[1] * scale;
              ctx.beginPath();
              ctx.arc(px, py, 2.5, 0, Math.PI * 2);
              ctx.fill();
            }
          });

          // 2. Mão Direita (21 pontos [x, y, z])
          if (Array.isArray(frame.right_hand)) {
            ctx.fillStyle = '#34d399';
            frame.right_hand.forEach(pt => {
              if (Array.isArray(pt) && pt.length >= 2) {
                const px = cx + pt[0] * scale;
                const py = cy + pt[1] * scale;
                ctx.beginPath();
                ctx.arc(px, py, 3.2, 0, Math.PI * 2);
                ctx.fill();
              }
            });
          }

          // 3. Mão Esquerda (21 pontos [x, y, z])
          if (Array.isArray(frame.left_hand)) {
            ctx.fillStyle = '#fbbf24';
            frame.left_hand.forEach(pt => {
              if (Array.isArray(pt) && pt.length >= 2) {
                const px = cx + pt[0] * scale;
                const py = cy + pt[1] * scale;
                ctx.beginPath();
                ctx.arc(px, py, 3.2, 0, Math.PI * 2);
                ctx.fill();
              }
            });
          }
        } else {
          // Fallback para formato legado de imagem com frame.corpo e frame.maos
          ctx.fillStyle = '#38bdf8';
          (frame.corpo || []).forEach(pt => {
            ctx.beginPath();
            ctx.arc(pt.x * canvas.width, pt.y * canvas.height, 3, 0, Math.PI * 2);
            ctx.fill();
          });

          (frame.maos || []).forEach(mao => {
            ctx.fillStyle = mao.lado === 'Right' ? '#34d399' : '#fbbf24';
            (mao.keypoints || []).forEach(kp => {
              ctx.beginPath();
              ctx.arc(kp.x * canvas.width, kp.y * canvas.height, 3.5, 0, Math.PI * 2);
              ctx.fill();
            });
          });
        }

        currentTrajIndex = (currentTrajIndex + 0.5 * currentSpeedFactor) % currentTrajFrames.length;
      }
      requestAnimationFrame(drawTrajectoryLoop);
    }

    setInterval(fetchState, 700);
    setInterval(pollVideoEstado, 2000);
    fetchState();
    pollVideoEstado();
    requestAnimationFrame(drawTrajectoryLoop);
  </script>
</body>
</html>
"""


class A6HTTPRequestHandler(BaseHTTPRequestHandler):
    backend: A6ApplicationBackend = None  # Injetado no main()

    def log_message(self, format: str, *args: Any):
        # Silencia logs repetitivos de polling de /api/state e /video/estado
        first = args[0] if args else ""
        if "/api/state" not in first and "/video/estado" not in first:
            log.info("%s - %s", self.address_string(), format % args)

    def _send_json(self, data: Any, status: int = 200):
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path in ("/", "/index.html"):
            raw = INDEX_HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return

        if path == "/api/state":
            self._send_json(self.backend.get_state())
            return

        if path == "/video/estado":
            self._send_json(self.backend.get_video_state())
            return

        if path == "/video/arquivo":
            video_path = self.backend.get_video_path()
            if not video_path:
                self.send_error(404, "Arquivo de vídeo não encontrado (verifique A6_VIDEO_PATH)")
                return
            file_size = video_path.stat().st_size
            range_header = self.headers.get("Range")
            if range_header and range_header.startswith("bytes="):
                try:
                    spec = range_header.replace("bytes=", "", 1).split(",")[0].strip()
                    start_s, end_s = spec.split("-", 1)
                    start = int(start_s) if start_s else 0
                    end = int(end_s) if end_s else file_size - 1
                    end = min(end, file_size - 1)
                    if start > end or start >= file_size:
                        self.send_error(416, "Range Not Satisfiable")
                        return
                    length = end - start + 1
                    with video_path.open("rb") as f:
                        f.seek(start)
                        chunk = f.read(length)
                    self.send_response(206)
                    self.send_header("Content-Type", "video/mp4")
                    self.send_header("Accept-Ranges", "bytes")
                    self.send_header("Content-Range", f"bytes {start}-{end}/{file_size}")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.end_headers()
                    self.wfile.write(chunk)
                    return
                except Exception:
                    pass
            raw = video_path.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return

        # Serve arquivos estáticos de avatar (.glb, .png, etc.)
        if path.startswith("/avatar/"):
            rel_path = path.lstrip("/")
            file_path = (BASE_DIR / rel_path).resolve()
            # Se aluno_corrigido.glb ainda não foi gerado, faz fallback automático para avatar/ybot.glb
            if not file_path.exists() and file_path.name == "aluno_corrigido.glb":
                file_path = (BASE_DIR / "avatar" / "ybot.glb").resolve()
            if file_path.exists() and file_path.is_file():
                mime, _ = mimetypes.guess_type(str(file_path))
                if file_path.suffix.lower() == ".glb":
                    mime = "model/gltf-binary"
                raw = file_path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", mime or "application/octet-stream")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return

        self.send_error(404, "Arquivo não encontrado")

    def do_POST(self):
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}

        if parsed.path == "/api/translate":
            res = self.backend.translate_pt_to_libras(
                text=body.get("text", ""),
                speed_factor=float(body.get("speed_factor", 1.0)),
                explicit_marker=body.get("explicit_marker"),
                force_raw_glosses=body.get("force_raw_glosses"),
            )
            self._send_json(res)
            return

        if parsed.path == "/api/i4_sign":
            res = self.backend.inject_i4_sign(
                sign=body.get("sign", "ALUNO"),
                confidence=float(body.get("confidence", 0.90)),
                alternatives=body.get("alternatives", []),
                facial_marker=body.get("facial_marker"),
                gap_seconds=float(body.get("gap_seconds", 0.5)),
            )
            self._send_json(res)
            return

        if parsed.path == "/api/kafka_ingest":
            res = self.backend.ingest_ods_event(body)
            self._send_json(res)
            return

        if parsed.path == "/api/accept_suggestion":
            res = self.backend.apply_user_suggestion_on_active_context(
                original_gloss=body.get("original_gloss", ""),
                chosen_gloss=body.get("chosen_gloss", ""),
            )
            self._send_json(res)
            return

        if parsed.path.startswith("/sugestoes/") and parsed.path.endswith("/escolher"):
            parts = [p for p in parsed.path.split("/") if p]
            if len(parts) == 3 and parts[0] == "sugestoes" and parts[2] == "escolher":
                suggestion_id = parts[1]
                res = self.backend.resolve_suggestion(
                    suggestion_id=suggestion_id,
                    chosen_gloss=body.get("chosen_gloss") or body.get("gloss"),
                    action=body.get("action", "choose"),
                )
                status = 200 if res.get("status") == "OK" else 404
                self._send_json(res, status=status)
                return

        if parsed.path == "/api/close_sentence":
            res = self.backend.close_current_sentence_now()
            self._send_json(res or {"status": "EMPTY"})
            return

        if parsed.path == "/api/capture_sign":
            res = self.backend.capture_new_lexicon_sign(
                sign_label=body.get("sign_label", "PROFESSOR"),
            )
            self._send_json(res)
            return

        self.send_error(404, "Endpoint não encontrado")


def main():
    ap = argparse.ArgumentParser(description="Servidor Web da Aplicação A6 (Camada 4 · Libras)")
    ap.add_argument("--host", default="0.0.0.0", help="Host para bind (0.0.0.0 para nuvem/rede)")
    ap.add_argument("--port", type=int, default=8080, help="Porta HTTP (padrão: 8080)")
    ap.add_argument("--no-mock", action="store_true", help="Desativa o Mock integrado de S6/I4")
    args = ap.parse_args()

    backend = A6ApplicationBackend(
        start_kafka=True,
        start_mock_neighbors=not args.no_mock,
    )
    A6HTTPRequestHandler.backend = backend

    server = ThreadingHTTPServer((args.host, args.port), A6HTTPRequestHandler)
    log.info("=" * 72)
    log.info(" SERVIDOR WEB A6 INICIADO COM SUCESSO!")
    log.info(" -> Acesse no navegador: http://localhost:%d", args.port)
    log.info(" -> Broker Kafka configurado: %s", get_bootstrap_servers())
    log.info("=" * 72)

    # Popula exemplo inicial em background sem travar a abertura imediata da porta HTTP
    threading.Thread(
        target=lambda: backend.translate_pt_to_libras("Amanhã o estudante desejar estudar no colégio?", speed_factor=1.0),
        daemon=True,
    ).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Encerrando servidor A6...")
        server.server_close()


if __name__ == "__main__":
    main()

