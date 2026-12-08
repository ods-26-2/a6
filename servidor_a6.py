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
        self.latest_s6_trajectory: Optional[Dict[str, Any]] = None
        self.use_mock_neighbors = start_mock_neighbors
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
                        if isinstance(res, dict) and res.get("trajectory_file"):
                            self._render_trajectory_file_async(Path(res["trajectory_file"]), res)
                        elif isinstance(res, dict) and res.get("trajectory_ref"):
                            self._handle_s6_reply_trajectory(res["trajectory_ref"])
                        with self._lock:
                            res_summary = {k: v for k, v in res.items() if k != "frames"} if isinstance(res, dict) else res
                            self.recent_events.insert(0, {
                                "timestamp": time.strftime("%H:%M:%S"),
                                "result": res_summary,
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

        # Se `--no-mock` estiver ativo, NUNCA cai no mock_service
        if not self.use_mock_neighbors:
            if not self.kafka_connected:
                reply_payload = {
                    "status": "ERRO_KAFKA_DESCONECTADO",
                    "fps": 0.0,
                    "frame_count": 0,
                    "duration_ms": 0,
                    "trajectory_ref": f"Kafka ({self.worker.bootstrap}) desconectado",
                    "unknown_signs": [],
                }
                eval_reply = self.pipeline.evaluate_s6_synthesis_reply(reply_payload)
                return {
                    "timestamp": time.strftime("%H:%M:%S"),
                    "preparation": prep,
                    "s6_command_envelope": cmd_env,
                    "s6_reply_payload": reply_payload,
                    "s6_reply_evaluation": eval_reply,
                    "trajectory_preview_frames": [],
                    "trajectory_filename": "",
                    "glb_url": None,
                }

            prev_key = self.latest_s6_trajectory.get("key") if self.latest_s6_trajectory else None
            deadline = time.time() + 18.0
            while time.time() < deadline:
                cur = self.latest_s6_trajectory
                if cur and cur.get("key") != prev_key:
                    reply_payload = {
                        "status": "OK",
                        "fps": cur.get("fps", 25.0),
                        "frame_count": cur.get("frame_count", 0),
                        "duration_ms": cur.get("duration_ms", 0),
                        "trajectory_ref": f"kafka://ods.s6.synthesis.trajectory/{cur.get('trajectory_id')}",
                        "unknown_signs": [],
                    }
                    eval_reply = self.pipeline.evaluate_s6_synthesis_reply(reply_payload)
                    record = {
                        "timestamp": time.strftime("%H:%M:%S"),
                        "preparation": prep,
                        "s6_command_envelope": cmd_env,
                        "s6_reply_payload": reply_payload,
                        "s6_reply_evaluation": eval_reply,
                        "trajectory_preview_frames": cur.get("preview_frames", []),
                        "trajectory_filename": cur.get("trajectory_filename", ""),
                        "glb_url": cur.get("glb_url"),
                    }
                    with self._lock:
                        self.synthesis_history.insert(0, record)
                        self.synthesis_history = self.synthesis_history[:15]
                    return record
                time.sleep(0.25)

            # Caso o S6 real demore mais de 12s, o polling de `/api/state` atualizará o avatar assim que chegar
            reply_payload = {
                "status": "ENVIADO_AO_BARRAMENTO",
                "fps": 25.0,
                "frame_count": 0,
                "duration_ms": 0,
                "trajectory_ref": "aguardando ods.s6.synthesis.trajectory...",
                "unknown_signs": [],
            }
            eval_reply = self.pipeline.evaluate_s6_synthesis_reply(reply_payload)
            record = {
                "timestamp": time.strftime("%H:%M:%S"),
                "preparation": prep,
                "s6_command_envelope": cmd_env,
                "s6_reply_payload": reply_payload,
                "s6_reply_evaluation": eval_reply,
                "trajectory_preview_frames": [],
                "trajectory_filename": "",
                "glb_url": None,
            }
            with self._lock:
                self.synthesis_history.insert(0, record)
                self.synthesis_history = self.synthesis_history[:15]
            return record

        # Modo local/com mock: garante resposta imediata processando pelo handler S6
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

    def _render_trajectory_file_async(self, traj_path: Path, meta: Optional[Dict[str, Any]] = None):
        """Gera o .glb a partir de um JSON de trajetória salvo em `avatar/entry/` e atualiza `latest_s6_trajectory`."""
        def _worker():
            try:
                candidatos_py = [
                    BASE_DIR / ".venv" / "blender" / "bin" / "python",
                    BASE_DIR / ".venv" / "blender" / "Scripts" / "python.exe",
                    BASE_DIR / "envs" / "blender" / "bin" / "python",
                    BASE_DIR / "envs" / "blender" / "Scripts" / "python.exe",
                ]
                py_blender = next((str(p) for p in candidatos_py if p.exists() or p.is_symlink()), None)
                glb_url = "/avatar/saida/aluno_corrigido.glb"
                if py_blender and traj_path.is_file():
                    cmd = [py_blender, str(BASE_DIR / "avatar" / "generate_video.py"), "--arquivo", str(traj_path)]
                    proc = subprocess.run(cmd, timeout=45, capture_output=True, text=True)
                    if proc.returncode == 0:
                        target_glb = BASE_DIR / "avatar" / "saida" / f"{traj_path.stem}.glb"
                        if target_glb.exists():
                            glb_url = f"/avatar/saida/{traj_path.stem}.glb"
                        else:
                            glb_url = f"/avatar/saida/aluno_corrigido.glb?t={int(time.time() * 1000)}"
                    else:
                        log.warning("generate_video.py falhou (código %d): %s", proc.returncode, proc.stderr)
                m = meta or {}
                self.latest_s6_trajectory = {
                    "key": f"{m.get('trajectory_id', traj_path.stem)}:{time.time()}",
                    "trajectory_id": m.get("trajectory_id", traj_path.stem),
                    "trajectory_filename": traj_path.name,
                    "glb_url": glb_url,
                    "fps": m.get("fps", 25.0),
                    "frame_count": m.get("frame_count", len(m.get("frames", []))),
                    "duration_ms": m.get("duration_ms"),
                    "preview_frames": m.get("frames", []),
                }
                log.info("Avatar 3D atualizado pela trajetória do barramento: %s", glb_url)
            except Exception as exc:
                log.warning("Falha ao renderizar trajetória '%s': %s", traj_path, exc)

        threading.Thread(target=_worker, daemon=True).start()

    def _handle_s6_reply_trajectory(self, trajectory_ref: str):
        """Copia a trajetória gerada pelo S6 (via pasta local, HTTP ou docker cp em S6_CONTAINER) e gera o .glb."""
        def _worker():
            try:
                from avatar.servico_avatar import buscar_trajetoria
                entry_dir = BASE_DIR / "avatar" / "entry"
                traj_path = buscar_trajetoria(trajectory_ref, entry_dir, allow_mock=self.use_mock_neighbors)
                self._render_trajectory_file_async(traj_path, {"trajectory_id": traj_path.stem})
            except Exception as exc:
                log.info("Reply S6 recebida ('%s'), aguardando trajetória completa em `ods.s6.synthesis.trajectory` (%s)", trajectory_ref, exc)

        threading.Thread(target=_worker, daemon=True).start()

    def ingest_ods_event(self, envelope: Dict[str, Any]) -> Dict[str, Any]:
        """Processa um envelope ODS recebido diretamente via HTTP (fallback quando Kafka está offline)."""
        raw_bytes = json.dumps(envelope, ensure_ascii=False).encode("utf-8")
        res = self.worker.process_message(raw_bytes)
        if res is not None:
            if isinstance(res, dict) and res.get("trajectory_file"):
                self._render_trajectory_file_async(Path(res["trajectory_file"]), res)
            elif isinstance(res, dict) and res.get("trajectory_ref"):
                self._handle_s6_reply_trajectory(res["trajectory_ref"])
            with self._lock:
                res_summary = {k: v for k, v in res.items() if k != "frames"} if isinstance(res, dict) else res
                self.recent_events.insert(0, {
                    "timestamp": time.strftime("%H:%M:%S"),
                    "result": res_summary,
                })
                self.recent_events = self.recent_events[:30]
        return {"status": "OK", "result": {k: v for k, v in res.items() if k != "frames"} if isinstance(res, dict) else res}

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
        candidates: List[str] = []

        # Se a sessão ativa do P4 informou `source_id: "file_<nome>"` (ex: file_VER6), tenta achar o MP4 correspondente
        sess = self.worker.current_session
        source_id = str(sess.get("source_id") or "") if isinstance(sess, dict) else ""
        if source_id.startswith("file_"):
            stem = source_id[5:]
            if stem:
                video_dir = os.environ.get("A6_VIDEO_DIR", "").strip()
                if video_dir:
                    candidates.append(str(Path(video_dir) / f"{stem}.mp4"))
                candidates.extend([
                    f"videos/{stem}.mp4",
                    f"../videos/{stem}.mp4",
                    f"avatar/saida/{stem}.mp4",
                ])

        candidates.extend([raw, "avatar/saida/traj_f9b74625d5.mp4", "avatar/saida/frase.mp4"])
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
            "latest_s6_trajectory": self.latest_s6_trajectory,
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
  <title>Tradutor Bidirecional de LIBRAS &amp; Intérprete 3D</title>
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

    /* Controles do Player de Vídeo */
    .video-controls-bar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-top: 10px;
      flex-wrap: wrap;
    }
    .video-btn-group {
      display: flex;
      gap: 8px;
      flex: 1;
    }
    .video-ctrl-btn {
      flex: 1;
      padding: 8px 12px;
      font-size: 0.82rem;
      border-radius: 9px;
      background: rgba(56, 189, 248, 0.14);
      color: var(--primary);
      border: 1px solid rgba(56, 189, 248, 0.35);
      box-shadow: none;
    }
    .video-ctrl-btn:hover {
      background: rgba(56, 189, 248, 0.26);
    }

    details.demo-panel {
      background: var(--inset);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 10px 12px;
    }
    details.demo-panel summary {
      cursor: pointer;
      font-size: 0.8rem;
      font-weight: 700;
      color: var(--muted);
      user-select: none;
      list-style: none;
      display: flex;
      align-items: center;
      justify-content: space-between;
    }
    details.demo-panel summary::-webkit-details-marker { display: none; }
    details.demo-panel[open] summary {
      color: var(--text);
      margin-bottom: 8px;
    }

    /* Popups de Erro e Alertas para o Cliente */
    .popup-container {
      position: fixed;
      top: 20px;
      right: 20px;
      z-index: 10050;
      display: flex;
      flex-direction: column;
      gap: 10px;
      max-width: 400px;
      width: calc(100% - 32px);
      pointer-events: none;
    }
    .error-popup {
      pointer-events: auto;
      background: rgba(15, 23, 42, 0.97);
      backdrop-filter: blur(14px);
      border-radius: 14px;
      padding: 14px 16px;
      border: 1px solid rgba(248, 113, 113, 0.55);
      box-shadow: 0 18px 40px -10px rgba(0, 0, 0, 0.75);
      display: flex;
      align-items: flex-start;
      gap: 12px;
      animation: popupSlideIn 0.24s cubic-bezier(0.16, 1, 0.3, 1);
      position: relative;
      overflow: hidden;
    }
    .error-popup.warn {
      border-color: rgba(251, 191, 36, 0.55);
    }
    .error-popup.info {
      border-color: rgba(56, 189, 248, 0.55);
    }
    .error-popup-icon {
      font-size: 1.25rem;
      line-height: 1.2;
      flex-shrink: 0;
    }
    .error-popup-body {
      flex: 1;
      min-width: 0;
    }
    .error-popup-title {
      font-size: 0.9rem;
      font-weight: 800;
      color: #fecaca;
      margin-bottom: 3px;
    }
    .error-popup.warn .error-popup-title { color: #fde68a; }
    .error-popup.info .error-popup-title { color: #bae6fd; }
    .error-popup-msg {
      font-size: 0.81rem;
      color: var(--text);
      line-height: 1.45;
      word-break: break-word;
    }
    .error-popup-close {
      background: transparent;
      border: none;
      color: var(--muted);
      font-size: 1rem;
      padding: 2px 6px;
      border-radius: 6px;
      box-shadow: none;
      cursor: pointer;
      line-height: 1;
    }
    .error-popup-close:hover {
      background: rgba(148, 163, 184, 0.16);
      color: var(--text);
      transform: none;
    }
    @keyframes popupSlideIn {
      from { opacity: 0; transform: translateY(-10px) scale(0.97); }
      to { opacity: 1; transform: translateY(0) scale(1); }
    }
  </style>
</head>
<body>
  <!-- CONTAINER DE POPUPS DE ERRO / AVISO -->
  <div id="popupContainer" class="popup-container" role="region" aria-live="assertive" aria-label="Notificações do sistema"></div>

  <div class="app-shell">
    <header>
      <div class="brand">
        <div class="brand-icon" aria-hidden="true">🤟</div>
        <div>
          <h1>Tradutor Bidirecional de LIBRAS</h1>
          <div class="brand-sub">
            Comunicação acessível em tempo real entre Português e Língua Brasileira de Sinais com Intérprete 3D
          </div>
        </div>
      </div>
      <div class="header-badges">
        <span id="systemBadge" class="badge ok"><span class="pulse-dot"></span> Tradutor Online</span>
        <span id="lexiconBadge" class="badge ok">📖 Vocabulário: 94 sinais</span>
      </div>
    </header>

    <div class="grid">
      <!-- COLUNA 1: PORTUGUÊS -> LIBRAS -->
      <section class="card">
        <div class="card-title">
          <h2><span>💬</span> Português ➔ LIBRAS</h2>
          <span class="step-tag">Texto para Sinais</span>
        </div>

        <div>
          <label for="ptInput">
            <span>Digite a frase em Português</span>
          </label>
          <input
            type="text"
            id="ptInput"
            placeholder="Ex: Bom dia, quero solicitar religar luz na rua"
            value="Bom dia, quero solicitar religar luz na rua"
            onkeydown="if(event.key==='Enter') translatePtToLibras();"
          />
          <div class="quick-examples">
            <span class="quick-label">Sugestões:</span>
            <button type="button" class="chip-btn" onclick="useQuickPhrase('Bom dia, quero solicitar religar luz na rua')">Religar luz</button>
            <button type="button" class="chip-btn" onclick="useQuickPhrase('Boa tarde, informar energia oscilar somente alguns cômodos')">Energia instável</button>
            <button type="button" class="chip-btn" onclick="useQuickPhrase('Por favor, quanto custa o serviço?')">Quanto custa?</button>
            <button type="button" class="chip-btn" onclick="useQuickPhrase('Oi, tudo bem? Qual seu nome?')">Apresentação</button>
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
              <option value="AUTO">Automática pela frase</option>
              <option value="INTERROGATIVA_SN">Pergunta (Sim / Não)</option>
              <option value="INTERROGATIVA_QU">Pergunta Aberta (Qual / Quanto / Cadê)</option>
              <option value="NEGACAO">Negação</option>
              <option value="AFIRMACAO">Afirmação</option>
              <option value="INTENSIDADE">Ênfase / Exclamação</option>
              <option value="NEUTRO">Neutra</option>
            </select>
          </div>
        </div>

        <div class="row">
          <button id="translateBtn" onclick="translatePtToLibras()" style="flex:2;">
            🤟 Traduzir para LIBRAS
          </button>
          <button
            type="button"
            class="secondary"
            onclick="clearPtInput()"
            title="Limpar campo de texto"
          >
            🧹 Limpar
          </button>
        </div>

        <div id="s6ResultBox" class="box">
          <div style="color:var(--muted); text-align:center; padding:8px 0;">
            Digite uma frase acima e clique em <b>Traduzir para LIBRAS</b> para visualizar os sinais no Intérprete 3D.
          </div>
        </div>

        <hr class="divider" />

        <div class="sub-section-title">
          <span>🎥 Cadastrar Novo Sinal no Vocabulário</span>
        </div>
        <div class="row">
          <input type="text" id="captureInput" placeholder="Nome do novo sinal (ex: ATENDIMENTO)" value="" />
          <button class="secondary" onclick="captureSignI4()" style="white-space:nowrap;">🎥 Gravar Sinal</button>
        </div>
        <div id="captureBox" class="box" style="display:none;"></div>
      </section>

      <!-- COLUNA 2: LIBRAS -> PORTUGUÊS -->
      <section class="card">
        <div class="card-title">
          <h2><span>👁️</span> LIBRAS ➔ Português</h2>
          <span class="step-tag">Sinais para Texto</span>
        </div>

        <div class="section-subtitle">
          Realize os sinais diante da câmera. Uma pausa natural de 3 segundos encerra a frase e apresenta a tradução em Português.
        </div>

        <div id="videoSyncBox" class="video-sync-box">
          <div class="box-header" style="margin-bottom:8px;">
            <span>🎬 Vídeo da Câmera</span>
            <span id="videoSyncBadge" class="badge">Pronto</span>
          </div>
          <div class="video-stage-wrap">
            <div class="video-paused-banner">⏸️ VÍDEO PAUSADO — CONFIRME O SINAL PARA CONTINUAR</div>
            <video id="jetsonVideo" autoplay muted playsinline></video>
          </div>
          <div class="video-controls-bar">
            <div class="video-btn-group">
              <button id="videoPauseBtn" type="button" class="video-ctrl-btn" onclick="toggleVideoPause()">
                ⏸️ Pausar Vídeo
              </button>
              <button id="videoReplayBtn" type="button" class="video-ctrl-btn" onclick="replayVideo()">
                🔄 Replay
              </button>
            </div>
            <code id="videoTimecode">▶ 0.0s / 0.0s</code>
          </div>
          <div id="videoSessionInfo" style="margin-top:6px; font-size:0.75rem; color:var(--muted);">
            Reprodução única (sem repetição automática). Use Pausar ou Replay quando desejar.
          </div>
        </div>

        <div class="box" style="border-color: rgba(56, 189, 248, 0.25);">
          <div class="box-header" style="color:var(--primary);">
            <span>🟢 Frase em Andamento</span>
            <button type="button" class="ok-btn" style="padding:5px 10px; font-size:0.75rem;" onclick="closeSentenceNow()">
              ✅ Concluir Frase
            </button>
          </div>
          <div id="activeContextBox">Aguardando sinais em LIBRAS...</div>
        </div>

        <div class="box">
          <div class="box-header" style="color:var(--ok);">
            <span>📚 Frases Traduzidas</span>
          </div>
          <div id="closedSentencesBox" class="closed-scroll">Nenhuma frase traduzida ainda.</div>
        </div>

        <details class="demo-panel">
          <summary>
            <span>🧪 Testar Reconhecimento com Exemplos</span>
            <span style="font-size:0.72rem;">▼</span>
          </summary>
          <div class="sim-grid">
            <button class="secondary" onclick="sendI4Sign('BOM_DIA', 0.95, [], 'NEUTRO', 0.4)">
              ➕ 'BOM DIA' <span style="opacity:0.65;font-size:0.74rem;margin-left:auto;">95%</span>
            </button>
            <button class="secondary" onclick="sendI4Sign('QUERO', 0.91, [], 'NEUTRO', 0.4)">
              ➕ 'QUERO' <span style="opacity:0.65;font-size:0.74rem;margin-left:auto;">91%</span>
            </button>
            <button class="secondary" onclick="sendI4Sign('RELIGAR', 0.93, [], 'NEUTRO', 0.4)">
              ➕ 'RELIGAR' <span style="opacity:0.65;font-size:0.74rem;margin-left:auto;">93%</span>
            </button>
            <button class="secondary" onclick="sendI4Sign('LUZ', 0.90, [], 'NEUTRO', 0.4)">
              ➕ 'LUZ' <span style="opacity:0.65;font-size:0.74rem;margin-left:auto;">90%</span>
            </button>
            <button class="warn-btn full-span" onclick="sendI4Sign('OSCELAR', 0.56, [{sign:'FALTAR',confidence:0.34},{sign:'CAIR',confidence:0.10}], 'NEUTRO', 0.4)">
              ⚠️ Testar Dúvida de Sinal ('OSCELAR' ➔ Sugere 'FALTAR')
            </button>
          </div>
        </details>
      </section>

      <!-- COLUNA 3: INTÉRPRETE VIRTUAL 3D & MOVIMENTO ESPELHADO -->
      <section class="card avatar-col">
        <div class="card-title">
          <h2><span>🤖</span> Intérprete Virtual 3D</h2>
          <select id="glbSelect" onchange="changeGlbModel(this.value)" style="width:auto; max-width:210px; padding:6px 10px; font-size:0.8rem;">
            <option value="/avatar/saida/aluno_corrigido.glb">Animação Atual</option>
            <option value="/avatar/ybot.glb">Posição Inicial</option>
          </select>
        </div>

        <div class="stage-3d">
          <model-viewer
            id="avatarViewer"
            src="/avatar/saida/aluno_corrigido.glb"
            animation-name="ArmatureAction"
            camera-controls
            shadow-intensity="1"
            ar>
          </model-viewer>
        </div>

        <div class="row">
          <button id="avatarPauseBtn" type="button" class="replay-btn" style="flex:1;" onclick="toggleAvatarPause()">
            ⏸️ Pausar Animação
          </button>
          <button type="button" class="replay-btn" style="flex:1;" onclick="replayAvatar()">
            🔄 Replay da Animação
          </button>
        </div>

        <div class="box">
          <div class="box-header">
            <span>✨ Prévia do Movimento (Espelhada)</span>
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
            <span id="vocabBoxTitle">📖 Vocabulário Disponível (94 Sinais)</span>
          </div>
          <input
            type="text"
            id="lexiconFilter"
            placeholder="Buscar sinal no vocabulário (clique para inserir)..."
            oninput="filterLexicon(this.value)"
            style="padding:7px 10px; font-size:0.8rem; margin-bottom:8px;"
          />
          <div id="lexiconPills" class="pill-list" style="max-height:118px; overflow-y:auto;"></div>
        </div>
      </section>
    </div>
  </div>

  <!-- MODAL DE CONFIRMAÇÃO DE SINAL -->
  <div id="suggestionModal" class="suggestion-modal-backdrop" role="dialog" aria-modal="true">
    <div class="suggestion-modal">
      <div style="display:flex; justify-content:space-between; align-items:center; gap:10px;">
        <h3 style="color:var(--warn); font-size:1.05rem;">⚠️ Confirmação de Sinal</h3>
        <span id="modalConfBadge" class="badge warn">Confirmação</span>
      </div>
      <div id="modalDesc" style="font-size:0.88rem; color:var(--text);"></div>
      <div id="modalOptions" class="suggestion-options"></div>
      <div class="row" style="justify-content:flex-end; margin-top:4px;">
        <button id="modalKeepBtn" type="button" class="secondary" style="flex:1;">Manter Sinal</button>
        <button id="modalIgnoreBtn" type="button" class="secondary" style="flex:1;">Ignorar e Continuar</button>
      </div>
    </div>
  </div>

  <script>
    let currentTrajFrames = [];
    let currentTrajIndex = 0;
    let currentSpeedFactor = 1.0;
    let trajPaused = false;
    let avatarPaused = false;

    // Estado do player de vídeo (sem loop infinito, com pausa manual e replay)
    const ATRASO_S = 3;
    let aguardandoEscolha = false;
    let pausadoManual = false;
    let videoFinalizado = false;
    let sessaoAtual = null;
    let lastSyncedSessionId = null;
    let currentVideoId = null;
    let activeSuggestionId = null;
    let lastRenderedTrajKey = null;
    let consecutivePollErrors = 0;
    let connectionErrorShown = false;
    let lastVideoErrorSrc = null;

    const handledSuggestionIds = new Set();
    const notifiedSentenceErrors = new Set();

    const MARKER_LABELS = {
      INTERROGATIVA_SN: 'Pergunta (Sim/Não)',
      INTERROGATIVA_QU: 'Pergunta Aberta',
      NEGACAO: 'Negação',
      AFIRMACAO: 'Afirmação',
      INTENSIDADE: 'Ênfase',
      NEUTRO: 'Neutra'
    };

    function formatMarkerLabel(code) {
      return MARKER_LABELS[code] || code || 'Neutra';
    }

    function formatGlossDisplay(gloss) {
      return String(gloss || '').replace(/_/g, ' ');
    }

    // Sistema de Popups de Erro / Alerta amigáveis para o cliente
    function showErrorPopup(title, message, type = 'error', timeoutMs = 7000) {
      const container = document.getElementById('popupContainer');
      if (!container) return;

      // Evita duplicar exatamente o mesmo popup ainda aberto na tela
      const existing = Array.from(container.querySelectorAll('.error-popup-title'))
        .some(el => el.innerText === title && el.nextElementSibling && el.nextElementSibling.innerText === message);
      if (existing) return;

      const popup = document.createElement('div');
      popup.className = `error-popup ${type === 'error' ? '' : type}`.trim();
      const icon = type === 'warn' ? '⚠️' : (type === 'info' ? 'ℹ️' : '⛔');

      const iconEl = document.createElement('div');
      iconEl.className = 'error-popup-icon';
      iconEl.innerText = icon;

      const bodyEl = document.createElement('div');
      bodyEl.className = 'error-popup-body';

      const titleEl = document.createElement('div');
      titleEl.className = 'error-popup-title';
      titleEl.innerText = title;

      const msgEl = document.createElement('div');
      msgEl.className = 'error-popup-msg';
      msgEl.innerText = message;

      bodyEl.appendChild(titleEl);
      bodyEl.appendChild(msgEl);

      const closeBtn = document.createElement('button');
      closeBtn.type = 'button';
      closeBtn.className = 'error-popup-close';
      closeBtn.setAttribute('aria-label', 'Fechar alerta');
      closeBtn.innerText = '✕';
      closeBtn.onclick = () => popup.remove();

      popup.appendChild(iconEl);
      popup.appendChild(bodyEl);
      popup.appendChild(closeBtn);
      container.appendChild(popup);

      if (timeoutMs > 0) {
        let timer = setTimeout(() => popup.remove(), timeoutMs);
        popup.addEventListener('mouseenter', () => clearTimeout(timer));
        popup.addEventListener('mouseleave', () => {
          timer = setTimeout(() => popup.remove(), 3500);
        });
      }
    }

    function updateVideoControlsUI() {
      const video = document.getElementById('jetsonVideo');
      const pauseBtn = document.getElementById('videoPauseBtn');
      const badge = document.getElementById('videoSyncBadge');
      if (!video) return;

      if (pauseBtn) {
        if (video.ended || videoFinalizado) {
          pauseBtn.innerText = '▶️ Reproduzir Vídeo';
        } else if (video.paused) {
          pauseBtn.innerText = '▶️ Continuar Vídeo';
        } else {
          pauseBtn.innerText = '⏸️ Pausar Vídeo';
        }
      }

      if (badge) {
        if (aguardandoEscolha) {
          badge.innerText = '⏸️ Aguardando confirmação';
          badge.className = 'badge warn';
        } else if (video.ended || videoFinalizado) {
          badge.innerText = '⏹️ Concluído';
          badge.className = 'badge';
        } else if (video.paused) {
          badge.innerText = '⏸️ Pausado';
          badge.className = 'badge warn';
        } else {
          badge.innerText = '▶️ Em reprodução';
          badge.className = 'badge ok';
        }
      }
    }

    function toggleVideoPause() {
      const video = document.getElementById('jetsonVideo');
      if (!video) return;
      if (!video.src && !currentVideoId) {
        showErrorPopup('Vídeo indisponível', 'Nenhum vídeo ativo foi carregado no momento para reprodução.', 'warn');
        return;
      }
      if (aguardandoEscolha) {
        showErrorPopup('Confirmação pendente', 'Escolha uma opção na janela de confirmação de sinal antes de retomar o vídeo.', 'warn');
        return;
      }

      if (video.paused || video.ended) {
        if (video.ended || videoFinalizado) {
          video.currentTime = 0;
          videoFinalizado = false;
        }
        pausadoManual = false;
        video.play().catch(() => {
          showErrorPopup('Falha na reprodução', 'Não foi possível iniciar a reprodução do vídeo.', 'error');
        });
      } else {
        pausadoManual = true;
        video.pause();
      }
      updateVideoControlsUI();
    }

    function replayVideo() {
      const video = document.getElementById('jetsonVideo');
      if (!video) return;
      if (!video.src && !currentVideoId) {
        showErrorPopup('Vídeo indisponível', 'Nenhum vídeo ativo foi encontrado para reiniciar.', 'warn');
        return;
      }
      if (aguardandoEscolha) {
        showErrorPopup('Confirmação pendente', 'Conclua a confirmação do sinal antes de reiniciar o vídeo.', 'warn');
        return;
      }
      pausadoManual = false;
      videoFinalizado = false;
      video.currentTime = 0;
      video.play().catch(() => {
        showErrorPopup('Falha ao reiniciar vídeo', 'Não foi possível reproduzir o vídeo desde o início.', 'error');
      });
      updateVideoControlsUI();
    }

    async function pollVideoEstado() {
      try {
        const res = await fetch('/video/estado');
        if (!res.ok) return;
        const data = await res.json();
        const video = document.getElementById('jetsonVideo');
        const info = document.getElementById('videoSessionInfo');

        if (data.video && data.video !== currentVideoId) {
          currentVideoId = data.video;
          videoFinalizado = false;
          pausadoManual = false;
          if (video) {
            video.src = `/video/arquivo?v=${encodeURIComponent(data.video)}`;
            video.currentTime = 0;
            video.play().catch(() => {});
          }
        }

        sessaoAtual = data.sessao || null;
        if (sessaoAtual && sessaoAtual.session_id && sessaoAtual.session_id !== lastSyncedSessionId) {
          lastSyncedSessionId = sessaoAtual.session_id;
          // Quando uma nova sessão começa, reposiciona uma única vez (sem loop)
          if (video && !aguardandoEscolha && !pausadoManual && sessaoAtual.published_at && video.duration) {
            const pubMs = Date.parse(sessaoAtual.published_at);
            if (!Number.isNaN(pubMs)) {
              const decorrido = (Date.now() - pubMs) / 1000 - ATRASO_S;
              if (decorrido >= 0 && decorrido < video.duration) {
                videoFinalizado = false;
                video.currentTime = decorrido;
                video.play().catch(() => {});
              }
            }
          }
        }

        if (info) {
          if (sessaoAtual && sessaoAtual.published_at) {
            info.innerText = 'Transmissão sincronizada ativa (reprodução única, sem loop automático).';
          } else {
            info.innerText = 'Reprodução única (sem repetição automática). Use Pausar ou Replay quando desejar.';
          }
        }
        updateVideoControlsUI();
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
        tc.innerText = `⏸ ${(video.currentTime || 0).toFixed(1)}s / ${(video.duration || 0).toFixed(1)}s`;
      }
      updateVideoControlsUI();

      const confPct = Math.round((sug.confidence || 0) * 100);
      const confBadge = document.getElementById('modalConfBadge');
      if (confBadge) {
        confBadge.innerText = !sug.in_lexicon ? 'Sinal não cadastrado' : `Confiança ${confPct}%`;
      }

      const desc = document.getElementById('modalDesc');
      if (desc) {
        desc.innerHTML = `O sinal <span class="pill" style="border-color:var(--danger);color:var(--danger);">${formatGlossDisplay(sug.original_gloss)}</span> foi identificado com baixa certeza (<b>${confPct}%</b>). Selecione o sinal desejado para continuar:`;
      }

      const optsBox = document.getElementById('modalOptions');
      if (optsBox) {
        const alts = sug.alternatives || [];
        if (alts.length === 0) {
          optsBox.innerHTML = '<div style="color:var(--muted);font-size:0.84rem;">Nenhuma sugestão próxima encontrada no vocabulário.</div>';
        } else {
          optsBox.innerHTML = alts.map(a => {
            const pct = Math.round((a.confidence || 0) * 100);
            return `
              <button type="button" class="suggestion-choice-btn" onclick="chooseSuggestion('${sug.id}', '${a.gloss}', 'choose')">
                <span>👉 Usar <b>${formatGlossDisplay(a.gloss)}</b></span>
                <span class="badge ok">${pct}%</span>
              </button>
            `;
          }).join('');
        }
      }

      const keepBtn = document.getElementById('modalKeepBtn');
      const ignoreBtn = document.getElementById('modalIgnoreBtn');
      if (keepBtn) {
        keepBtn.innerText = `Manter '${formatGlossDisplay(sug.original_gloss)}'`;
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
        const res = await fetch(`/sugestoes/${encodeURIComponent(suggestionId)}/escolher`, {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({ chosen_gloss: chosenGloss, action: action || 'choose' })
        });
        if (!res.ok) {
          showErrorPopup('Erro ao confirmar sinal', 'Não foi possível registrar sua escolha. Tente novamente.', 'error');
        }
      } catch (e) {
        showErrorPopup('Erro de comunicação', 'Falha ao enviar a confirmação do sinal ao servidor.', 'error');
      }

      handledSuggestionIds.add(suggestionId);
      activeSuggestionId = null;
      aguardandoEscolha = false;

      const modal = document.getElementById('suggestionModal');
      if (modal) modal.classList.remove('open');

      const vbox = document.getElementById('videoSyncBox');
      if (vbox) vbox.classList.remove('paused-state');

      const video = document.getElementById('jetsonVideo');
      if (video && !pausadoManual && !videoFinalizado) {
        video.play().catch(() => {});
      }
      updateVideoControlsUI();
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

    function clearPtInput() {
      const inp = document.getElementById('ptInput');
      if (inp) {
        inp.value = '';
        inp.focus();
      }
    }

    function appendGlossToInput(gloss) {
      const inp = document.getElementById('ptInput');
      if (!inp) return;
      const phrasePart = formatGlossDisplay(gloss);
      const cur = inp.value.trim();
      inp.value = cur ? `${cur} ${phrasePart}` : phrasePart;
      inp.focus();
    }

    function filterLexicon(query) {
      const q = (query || '').trim().toUpperCase();
      const pills = document.querySelectorAll('#lexiconPills .pill');
      pills.forEach(p => {
        const text = (p.innerText || '').toUpperCase();
        const raw = (p.getAttribute('data-gloss') || '').toUpperCase();
        p.style.display = (!q || text.includes(q) || raw.includes(q)) ? 'inline-flex' : 'none';
      });
    }

    function applySpeedToViewer(speed) {
      currentSpeedFactor = parseFloat(speed) || 1.0;
      const viewer = document.getElementById('avatarViewer');
      if (viewer) viewer.timeScale = currentSpeedFactor;
    }

    function toggleAvatarPause() {
      const viewer = document.getElementById('avatarViewer');
      const btn = document.getElementById('avatarPauseBtn');
      if (!viewer) return;

      if (!avatarPaused) {
        avatarPaused = true;
        trajPaused = true;
        try { viewer.pause(); } catch (_) {}
        if (btn) btn.innerText = '▶️ Continuar Animação';
      } else {
        avatarPaused = false;
        trajPaused = false;
        if (currentTrajFrames.length > 0 && currentTrajIndex >= currentTrajFrames.length - 1) {
          currentTrajIndex = 0;
        }
        try { viewer.play({ repetitions: 1 }); } catch (e) { try { viewer.play(); } catch (_) {} }
        if (btn) btn.innerText = '⏸️ Pausar Animação';
      }
    }

    function replayAvatar() {
      const viewer = document.getElementById('avatarViewer');
      const btn = document.getElementById('avatarPauseBtn');
      avatarPaused = false;
      trajPaused = false;
      currentTrajIndex = 0;
      if (btn) btn.innerText = '⏸️ Pausar Animação';
      if (viewer) {
        viewer.currentTime = 0;
        try {
          const anims = viewer.availableAnimations || [];
          if (anims.includes('ArmatureAction')) {
            viewer.animationName = 'ArmatureAction';
          } else if (anims.length > 0) {
            viewer.animationName = anims[0];
          }
          viewer.play({ repetitions: 1 });
        } catch (e) {
          try { viewer.play(); } catch (_) {}
        }
      }
    }

    function changeGlbModel(src) {
      const viewer = document.getElementById('avatarViewer');
      avatarPaused = false;
      trajPaused = false;
      currentTrajIndex = 0;
      const btn = document.getElementById('avatarPauseBtn');
      if (btn) btn.innerText = '⏸️ Pausar Animação';
      if (viewer) {
        viewer.src = src;
        viewer.currentTime = 0;
        try {
          viewer.play({ repetitions: 1 });
        } catch (e) {
          try { viewer.play(); } catch (_) {}
        }
      }
    }

    // Configura o Intérprete 3D e o Player de Vídeo (sem loop infinito)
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
            avatarPaused = false;
            v.play({ repetitions: 1 });
          } catch (e) {
            try { v.play(); } catch (_) {}
          }
        });
        v.addEventListener('error', () => {
          showErrorPopup(
            'Erro ao carregar o Intérprete 3D',
            'Não foi possível carregar o modelo de animação 3D. Tente traduzir novamente ou clicar em Replay.',
            'error'
          );
        });
      }

      const video = document.getElementById('jetsonVideo');
      if (video) {
        video.loop = false;
        video.addEventListener('timeupdate', () => {
          const tc = document.getElementById('videoTimecode');
          if (tc) {
            const dur = Number.isFinite(video.duration) ? video.duration : 0;
            const stIcon = video.ended ? '⏹' : (video.paused ? '⏸' : '▶');
            tc.innerText = `${stIcon} ${(video.currentTime || 0).toFixed(1)}s / ${dur.toFixed(1)}s`;
          }
        });
        video.addEventListener('play', () => {
          videoFinalizado = false;
          updateVideoControlsUI();
        });
        video.addEventListener('pause', () => {
          updateVideoControlsUI();
        });
        video.addEventListener('ended', () => {
          videoFinalizado = true;
          updateVideoControlsUI();
        });
        video.addEventListener('error', () => {
          const srcAttr = video.getAttribute('src');
          if (srcAttr && srcAttr !== lastVideoErrorSrc) {
            lastVideoErrorSrc = srcAttr;
            showErrorPopup(
              'Não foi possível carregar o vídeo',
              'O arquivo de vídeo da câmera não está disponível ou falhou ao carregar.',
              'warn'
            );
          }
        });
      }
    });

    async function fetchState() {
      try {
        const res = await fetch('/api/state');
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const data = await res.json();

        consecutivePollErrors = 0;
        connectionErrorShown = false;

        const sb = document.getElementById('systemBadge');
        if (sb) {
          sb.innerHTML = '<span class="pulse-dot"></span> Tradutor Online';
          sb.className = 'badge ok';
        }

        const lexCount = data.lexicon_count || 94;
        const lb = document.getElementById('lexiconBadge');
        if (lb) lb.innerText = `📖 Vocabulário: ${lexCount} sinais`;
        const vt = document.getElementById('vocabBoxTitle');
        if (vt) vt.innerText = `📖 Vocabulário Disponível (${lexCount} Sinais)`;

        // Renderiza o vocabulário na primeira vez
        const lexContainer = document.getElementById('lexiconPills');
        if (lexContainer && lexContainer.children.length === 0 && data.lexicon_signs) {
          lexContainer.innerHTML = data.lexicon_signs.map(s =>
            `<span class="pill lex-item" data-gloss="${s.gloss}" title="Categoria: ${s.category} — Clique para inserir na frase" onclick="appendGlossToInput('${s.gloss}')">${formatGlossDisplay(s.gloss)}</span>`
          ).join('');
        }

        // Frase em andamento
        const actBox = document.getElementById('activeContextBox');
        if (!data.active_contexts || data.active_contexts.length === 0) {
          actBox.innerHTML = '<span style="color:var(--muted);">Aguardando sinais em LIBRAS...</span>';
        } else {
          actBox.innerHTML = data.active_contexts.map(ctx => {
            const detailsHtml = ctx.signs_detail.map(sd => {
              const pct = Math.round((sd.confidence || 0) * 100);
              if (sd.needs_suggestion && sd.alternatives && sd.alternatives.length > 0) {
                const btns = sd.alternatives.map(a =>
                  `<span class="pill sug" onclick="acceptSuggestion('${sd.gloss}', '${a.gloss}')" title="Clique para substituir por esta sugestão">👉 Sugestão: ${formatGlossDisplay(a.gloss)} (${Math.round(a.confidence*100)}%)</span>`
                ).join(' ');
                return `<div style="margin-top:6px;"><span class="pill" style="border-color:var(--danger);color:var(--danger);">${formatGlossDisplay(sd.gloss)} (${pct}%)</span> ${btns}</div>`;
              }
              return `<span class="pill gloss">${formatGlossDisplay(sd.gloss)}</span>`;
            }).join(' ');

            const markersLabel = (ctx.facial_markers || ['NEUTRO']).map(formatMarkerLabel).join(', ');
            const orderLabel = (ctx.grammatical_order || []).map(formatGlossDisplay).join(' ➔ ');

            return `
              <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:6px;">
                <div><b>Expressão detectada:</b> <span class="pill marker">${markersLabel}</span></div>
              </div>
              <div style="margin-top:8px;"><b>Sinais identificados:</b><div class="pill-list" style="margin-top:4px;">${detailsHtml}</div></div>
              <div style="margin-top:8px;"><b>Estrutura em LIBRAS:</b> <span class="pill gloss">${orderLabel}</span></div>
              <div style="margin-top:8px; font-size:0.78rem; color:var(--muted);">⏳ Aguardando pausa para concluir a tradução em Português...</div>
            `;
          }).join('<hr class="divider"/>');
        }

        // Frases traduzidas
        const closedBox = document.getElementById('closedSentencesBox');
        if (!data.closed_sentences || data.closed_sentences.length === 0) {
          closedBox.innerHTML = '<span style="color:var(--muted);">Nenhuma frase traduzida ainda.</span>';
        } else {
          closedBox.innerHTML = data.closed_sentences.map(c => {
            let translationHtml = '';
            if (c.portuguese_sentence) {
              translationHtml = `<div class="ai-quote" style="margin-top:6px;padding:8px 12px;font-size:0.9rem;"><span class="ai-quote-label">Tradução em Português</span>“${c.portuguese_sentence}”</div>`;
            } else if (c.qwen_status === 'GERANDO' || c.qwen_status === 'PENDENTE') {
              translationHtml = `<div style="margin-top:6px;font-size:0.8rem;color:var(--primary);">⏳ Formando frase em Português...</div>`;
            } else if (c.qwen_status === 'ERRO') {
              if (c.context_id && !notifiedSentenceErrors.has(c.context_id)) {
                notifiedSentenceErrors.add(c.context_id);
                showErrorPopup(
                  'Falha ao formar frase em Português',
                  'Os sinais foram reconhecidos, mas não foi possível gerar a frase completa automaticamente.',
                  'warn'
                );
              }
              translationHtml = `<div style="margin-top:6px;font-size:0.78rem;color:var(--danger);">⚠️ Não foi possível gerar a frase completa para estes sinais.</div>`;
            }

            const signsSeq = (c.raw_gloss_sequence || []).map(formatGlossDisplay).join(' · ');
            const markersText = (c.facial_markers || ['NEUTRO']).map(formatMarkerLabel).join(', ');

            return `
              <div class="closed-item">
                ${translationHtml}
                <div style="margin-top:6px; font-size:0.8rem;"><b>Sinais reconhecidos:</b> <span class="pill gloss">${signsSeq}</span></div>
                ${c.had_low_confidence_replacements ? `<div style="margin-top:4px;color:var(--warn);font-size:0.78rem;">💡 <b>Alternativa sugerida:</b> ${(c.suggested_corrected_sentence || []).map(formatGlossDisplay).join(' · ')}</div>` : ''}
                <div style="font-size:0.75rem; color:var(--accent); margin-top:5px;">Expressão Facial: ${markersText}</div>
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

        // Atualiza o Intérprete 3D e o canvas espelhado quando chega uma nova animação
        const s6Traj = data.latest_s6_trajectory;
        if (s6Traj && s6Traj.key && s6Traj.key !== lastRenderedTrajKey) {
          lastRenderedTrajKey = s6Traj.key;
          if (s6Traj.preview_frames && s6Traj.preview_frames.length > 0) {
            currentTrajFrames = s6Traj.preview_frames;
            currentTrajIndex = 0;
            trajPaused = false;
            const statusEl = document.getElementById('trajStatus');
            if (statusEl) statusEl.innerText = `Em reprodução (${currentTrajFrames.length} quadros)`;
          }
          if (s6Traj.glb_url) {
            const viewer = document.getElementById('avatarViewer');
            const glbSelect = document.getElementById('glbSelect');
            if (glbSelect) {
              let opt = Array.from(glbSelect.options).find(o => o.value === s6Traj.glb_url);
              if (!opt) {
                opt = document.createElement('option');
                opt.value = s6Traj.glb_url;
                opt.innerText = 'Última Tradução';
                glbSelect.insertBefore(opt, glbSelect.firstChild);
              }
              glbSelect.value = s6Traj.glb_url;
            }
            if (viewer) {
              avatarPaused = false;
              const btn = document.getElementById('avatarPauseBtn');
              if (btn) btn.innerText = '⏸️ Pausar Animação';
              viewer.src = s6Traj.glb_url;
              viewer.currentTime = 0;
              try { viewer.play({ repetitions: 1 }); } catch (e) { viewer.play(); }
            }
          }
        }
      } catch (e) {
        consecutivePollErrors += 1;
        if (consecutivePollErrors >= 3) {
          const sb = document.getElementById('systemBadge');
          if (sb) {
            sb.innerHTML = '<span class="pulse-dot"></span> Reconectando...';
            sb.className = 'badge warn';
          }
          if (!connectionErrorShown) {
            connectionErrorShown = true;
            showErrorPopup(
              'Conexão interrompida',
              'Perdemos a comunicação com o servidor do tradutor. Tentando reconectar automaticamente...',
              'error'
            );
          }
        }
      }
    }

    async function translatePtToLibras() {
      const inp = document.getElementById('ptInput');
      const text = (inp ? inp.value : '').trim();
      if (!text) {
        showErrorPopup(
          'Digite uma frase para traduzir',
          'O campo de texto está vazio. Escreva uma frase em Português ou clique em um sinal do vocabulário.',
          'warn'
        );
        if (inp) inp.focus();
        return;
      }

      const speed = parseFloat(document.getElementById('speedInput').value) || 1.0;
      const marker = document.getElementById('markerSelect').value;
      const btn = document.getElementById('translateBtn');
      if (btn) {
        btn.disabled = true;
        btn.innerText = '⏳ Gerando animação em LIBRAS...';
      }

      try {
        const res = await fetch('/api/translate', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({text, speed_factor: speed, explicit_marker: marker})
        });
        if (!res.ok) {
          throw new Error(`Erro HTTP ${res.status}`);
        }
        const data = await res.json();
        renderS6Result(data);
      } catch (err) {
        showErrorPopup(
          'Falha ao traduzir frase',
          'Não foi possível processar a tradução no momento. Verifique sua conexão e tente novamente.',
          'error'
        );
      } finally {
        if (btn) {
          btn.disabled = false;
          btn.innerText = '🤟 Traduzir para LIBRAS';
        }
      }
    }

    function renderS6Result(data) {
      const prep = data.preparation || {};
      const preVal = prep.pre_validation || {};
      const cmdPayload = prep.s6_command_payload || {};
      const rpl = data.s6_reply_payload || {};
      const ev = data.s6_reply_evaluation || {};
      const glossesList = cmdPayload.glosses || [];

      // Popups de erro / aviso conforme o resultado da tradução
      if (rpl.status === 'ERRO_KAFKA_DESCONECTADO') {
        showErrorPopup(
          'Serviço de animação indisponível',
          'O motor de geração de movimentos em LIBRAS está desconectado no momento. Tente novamente em instantes.',
          'error'
        );
      } else if (rpl.status === 'ERROR') {
        const errCode = (rpl.error && rpl.error.code) || '';
        if (errCode === 'EMPTY_SEQUENCE' || glossesList.length === 0) {
          showErrorPopup(
            'Palavras fora do vocabulário',
            'Nenhuma palavra digitada possui sinal correspondente no vocabulário atual. Consulte a lista de Vocabulário Disponível.',
            'warn'
          );
        } else {
          showErrorPopup(
            'Não foi possível gerar a animação',
            (rpl.error && rpl.error.message) || 'Ocorreu um erro ao montar a sequência de sinais em LIBRAS.',
            'error'
          );
        }
      } else if (glossesList.length === 0) {
        showErrorPopup(
          'Nenhum sinal identificado',
          'A frase informada não contém termos presentes no vocabulário disponível.',
          'warn'
        );
      } else if ((preVal.unresolved_words && preVal.unresolved_words.length > 0) || ev.has_unknown_signs) {
        const missing = []
          .concat(preVal.unresolved_words || [])
          .concat(ev.unknown_signs || []);
        const uniqueMissing = Array.from(new Set(missing.map(formatGlossDisplay)));
        showErrorPopup(
          'Alguns termos não estão no vocabulário',
          `Os seguintes termos não possuem sinal cadastrado e foram omitidos: ${uniqueMissing.join(', ')}.`,
          'warn'
        );
      }

      let corrHtml = '<span style="color:var(--ok); font-weight:600;">✅ Todos os sinais foram encontrados no vocabulário.</span>';
      if (preVal.word_corrections && preVal.word_corrections.length > 0) {
        corrHtml = preVal.word_corrections.map(w => {
          if (w.applied_gloss) {
            return `<div style="margin-bottom:4px;">💡 <b>Adaptação automática:</b> <code>"${w.original_word}"</code> ➔ <span class="pill gloss">${formatGlossDisplay(w.applied_gloss)}</span></div>`;
          }
          return `<div style="margin-bottom:4px; color:var(--warn);">⚠️ Termo sem sinal correspondente: <code>"${w.original_word}"</code></div>`;
        }).join('');
      }

      let unkHtml = '';
      if (ev.has_unknown_signs && ev.suggestions_for_unknown_signs) {
        const items = Object.entries(ev.suggestions_for_unknown_signs).map(([u, sugs]) => {
          if (!sugs || sugs.length === 0) return '';
          return `<div>💡 Sugestões para <b>"${formatGlossDisplay(u)}"</b>: ${sugs.map(s => `<span class="pill sug" onclick="useQuickPhrase('${formatGlossDisplay(s.gloss)}');translatePtToLibras();">${formatGlossDisplay(s.gloss)}</span>`).join(' ')}</div>`;
        }).filter(Boolean).join('');
        if (items) unkHtml = `<div style="margin-top:8px;">${items}</div>`;
      }

      const sequenceDisplay = glossesList.length > 0
        ? glossesList.map(formatGlossDisplay).join(' ➔ ')
        : 'Nenhum sinal válido';
      const markerText = formatMarkerLabel(prep.grammar && prep.grammar.facial_marker_applied);
      const durationSec = rpl.duration_ms ? `${(rpl.duration_ms / 1000).toFixed(1)}s` : null;

      let statusBadgeHtml = '<span class="badge ok">Animação Pronta</span>';
      if (rpl.status === 'ENVIADO_AO_BARRAMENTO') {
        statusBadgeHtml = '<span class="badge warn">Processando movimento...</span>';
      } else if (rpl.status && rpl.status !== 'OK') {
        statusBadgeHtml = '<span class="badge danger">Não concluído</span>';
      }

      document.getElementById('s6ResultBox').innerHTML = `
        ${corrHtml}
        <div style="margin-top:8px;"><b>Sequência em LIBRAS:</b> <span class="pill gloss">${sequenceDisplay}</span></div>
        <div style="margin-top:8px; display:flex; gap:8px; flex-wrap:wrap; align-items:center; justify-content:space-between;">
          <div style="display:flex; gap:8px; flex-wrap:wrap; align-items:center;">
            <span><b>Expressão:</b> <span class="pill marker">${markerText}</span></span>
            <span><b>Velocidade:</b> <code>${cmdPayload.speed_factor || 1.0}x</code></span>
            ${durationSec ? `<span style="color:var(--muted); font-size:0.8rem;">Duração: <b>${durationSec}</b></span>` : ''}
          </div>
          ${statusBadgeHtml}
        </div>
        ${unkHtml}
      `;

      if (data.trajectory_preview_frames && data.trajectory_preview_frames.length > 0) {
        currentTrajFrames = data.trajectory_preview_frames;
        currentTrajIndex = 0;
        trajPaused = false;
        const ts = document.getElementById('trajStatus');
        if (ts) ts.innerText = `Em reprodução (${currentTrajFrames.length} quadros)`;
      }

      // Atualiza o Intérprete 3D com a nova animação gerada
      if (data.glb_url) {
        const viewer = document.getElementById('avatarViewer');
        const glbSelect = document.getElementById('glbSelect');
        const glossesLabel = glossesList.length > 0 ? glossesList.map(formatGlossDisplay).join(' ') : 'Frase';

        if (glbSelect) {
          const itemText = `Tradução: ${glossesLabel}`;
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
          avatarPaused = false;
          const btn = document.getElementById('avatarPauseBtn');
          if (btn) btn.innerText = '⏸️ Pausar Animação';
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
      try {
        const res = await fetch('/api/i4_sign', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({sign, confidence, alternatives, facial_marker, gap_seconds})
        });
        if (!res.ok) throw new Error('Falha HTTP');
        fetchState();
      } catch (e) {
        showErrorPopup('Erro ao enviar sinal', 'Não foi possível registrar o sinal selecionado.', 'error');
      }
    }

    async function acceptSuggestion(original_gloss, chosen_gloss) {
      try {
        const res = await fetch('/api/accept_suggestion', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({original_gloss, chosen_gloss})
        });
        if (!res.ok) throw new Error('Falha HTTP');
        fetchState();
      } catch (e) {
        showErrorPopup('Erro ao aplicar sugestão', 'Não foi possível substituir o sinal no momento.', 'error');
      }
    }

    async function closeSentenceNow() {
      try {
        const res = await fetch('/api/close_sentence', {method: 'POST'});
        const data = await res.json();
        if (data && data.status === 'EMPTY') {
          showErrorPopup('Nenhum sinal em aberto', 'Realize ou selecione ao menos um sinal antes de concluir a frase.', 'info', 4500);
          return;
        }
        fetchState();
      } catch (e) {
        showErrorPopup('Erro ao concluir frase', 'Não foi possível finalizar a frase atual.', 'error');
      }
    }

    async function captureSignI4() {
      const inp = document.getElementById('captureInput');
      const sign_label = (inp ? inp.value : '').trim();
      if (!sign_label) {
        showErrorPopup(
          'Informe o nome do sinal',
          'Digite o nome do novo sinal que deseja cadastrar antes de iniciar a gravação.',
          'warn'
        );
        if (inp) inp.focus();
        return;
      }

      try {
        const res = await fetch('/api/capture_sign', {
          method: 'POST',
          headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({sign_label})
        });
        if (!res.ok) throw new Error('Falha HTTP');
        const data = await res.json();
        const box = document.getElementById('captureBox');
        box.style.display = 'block';
        box.innerHTML = `✅ Sinal <b>${formatGlossDisplay(data.reply.sign_label)}</b> gravado com sucesso (${data.reply.frame_count} quadros capturados).`;
        if (inp) inp.value = '';
      } catch (e) {
        showErrorPopup(
          'Falha na gravação do sinal',
          'Não foi possível concluir a captura do novo sinal pela câmera. Tente novamente.',
          'error'
        );
      }
    }

    // Conexões anatômicas para desenhar esqueleto 2D espelhado (mesma orientação do Intérprete 3D)
    const BODY_EDGES = [
      [11, 12], [11, 13], [13, 15], [12, 14], [14, 16], [11, 23], [12, 24], [23, 24]
    ];
    const HAND_EDGES = [
      [0,1],[1,2],[2,3],[3,4],
      [0,5],[5,6],[6,7],[7,8],
      [0,9],[9,10],[10,11],[11,12],
      [0,13],[13,14],[14,15],[15,16],
      [0,17],[17,18],[18,19],[19,20]
    ];

    function drawConnectedPoints(ctx, pts2d, edges, color, radius) {
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.6;
      edges.forEach(([a, b]) => {
        const pa = pts2d[a];
        const pb = pts2d[b];
        if (pa && pb) {
          ctx.beginPath();
          ctx.moveTo(pa[0], pa[1]);
          ctx.lineTo(pb[0], pb[1]);
          ctx.stroke();
        }
      });
      ctx.fillStyle = color;
      pts2d.forEach(p => {
        if (p) {
          ctx.beginPath();
          ctx.arc(p[0], p[1], radius, 0, Math.PI * 2);
          ctx.fill();
        }
      });
    }

    // Desenha os keypoints da trajetória ESPELHADOS horizontalmente (idêntico ao Avatar 3D: X -> -X e troca L/R)
    function drawTrajectoryLoop() {
      const canvas = document.getElementById('trajCanvas');
      if (canvas && currentTrajFrames.length > 0) {
        const ctx = canvas.getContext('2d');
        ctx.clearRect(0, 0, canvas.width, canvas.height);
        const clampedIdx = Math.min(Math.floor(currentTrajIndex), currentTrajFrames.length - 1);
        const frame = currentTrajFrames[Math.max(0, clampedIdx)];

        const bodyArr = Array.isArray(frame.body) ? frame.body : (Array.isArray(frame.pose) ? frame.pose : null);
        const isS6Format = bodyArr !== null && (frame.left_hand !== undefined || frame.right_hand !== undefined);

        if (isS6Format) {
          const cx = canvas.width / 2;
          const cy = canvas.height * 0.45;
          const scale = canvas.height * 0.35;

          // Espelhamento igual ao avatar (sx = -1.0 -> px = cx - pt[0] * scale)
          const mapPt = pt => (Array.isArray(pt) && pt.length >= 2)
            ? [cx - pt[0] * scale, cy + pt[1] * scale]
            : null;

          // 1. Corpo / Pose espelhado
          const body2d = bodyArr.map(mapPt);
          drawConnectedPoints(ctx, body2d, BODY_EDGES, '#38bdf8', 2.4);

          // 2. Com espelhamento do avatar (`_swap(side)`):
          // `left_hand` original passa a ser a Mão Direita do avatar (#34d399)
          // `right_hand` original passa a ser a Mão Esquerda do avatar (#fbbf24)
          if (Array.isArray(frame.left_hand) && frame.left_hand.length > 0) {
            const rhAvatar = frame.left_hand.map(mapPt);
            drawConnectedPoints(ctx, rhAvatar, HAND_EDGES, '#34d399', 2.9);
          }

          if (Array.isArray(frame.right_hand) && frame.right_hand.length > 0) {
            const lhAvatar = frame.right_hand.map(mapPt);
            drawConnectedPoints(ctx, lhAvatar, HAND_EDGES, '#fbbf24', 2.9);
          }
        } else {
          // Formato legado de imagem [0..1] espelhado horizontalmente: x -> (1 - x)
          ctx.fillStyle = '#38bdf8';
          (frame.corpo || []).forEach(pt => {
            ctx.beginPath();
            ctx.arc((1.0 - pt.x) * canvas.width, pt.y * canvas.height, 3, 0, Math.PI * 2);
            ctx.fill();
          });

          (frame.maos || []).forEach(mao => {
            ctx.fillStyle = mao.lado === 'Left' ? '#34d399' : '#fbbf24';
            (mao.keypoints || []).forEach(kp => {
              ctx.beginPath();
              ctx.arc((1.0 - kp.x) * canvas.width, kp.y * canvas.height, 3.5, 0, Math.PI * 2);
              ctx.fill();
            });
          });
        }

        // Avança até o último quadro e para (sem loop infinito; reinicia ao clicar em Replay ou nova tradução)
        if (!trajPaused) {
          if (currentTrajIndex < currentTrajFrames.length - 1) {
            currentTrajIndex = Math.min(
              currentTrajFrames.length - 1,
              currentTrajIndex + 0.5 * currentSpeedFactor
            );
            if (currentTrajIndex >= currentTrajFrames.length - 1) {
              const ts = document.getElementById('trajStatus');
              if (ts) ts.innerText = 'Concluído';
            }
          }
        }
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

    # Popula exemplo inicial apenas quando o mock estiver habilitado
    if not args.no_mock:
        threading.Thread(
            target=lambda: backend.translate_pt_to_libras("Bom dia, quero solicitar religar luz na rua", speed_factor=1.0),
            daemon=True,
        ).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Encerrando servidor A6...")
        server.server_close()


if __name__ == "__main__":
    main()

