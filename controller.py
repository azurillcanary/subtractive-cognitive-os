import sys
sys.dont_write_bytecode = True
import base64
import io
import json
import math
import os
import re
import shutil
import ssl
import subprocess
import tempfile
import threading
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import time
import kernel_ring0 as ring0
import timeline_store as tstore
import ingest_gate as igate

ENGINE_BACKEND = os.environ.get("ENGINE_BACKEND", "llama_cpp").strip().lower()
_DEFAULT_URLS_BY_BACKEND = {
    "yasakani": "http://127.0.0.1:8765",
    "llama_cpp": "http://127.0.0.1:8080",
    "lmstudio": "http://127.0.0.1:1234",
    "ollama": "http://127.0.0.1:11434",
    "openai": "http://127.0.0.1:8080",
}
DEFAULT_ENGINE_URL = _DEFAULT_URLS_BY_BACKEND.get(ENGINE_BACKEND, "http://127.0.0.1:8080")
LLAMA_URL = os.environ.get("ENGINE_URL", DEFAULT_ENGINE_URL).strip().rstrip("/")
ENGINE_MODEL = os.environ.get("ENGINE_MODEL", "default").strip() or "default"
ENGINE_API_KEY = os.environ.get("ENGINE_API_KEY", "").strip()
_LLAMA_ID_SLOT_RAW = os.environ.get("LLAMA_ID_SLOT", "").strip()
LLAMA_ID_SLOT = int(_LLAMA_ID_SLOT_RAW) if _LLAMA_ID_SLOT_RAW.lstrip("-").isdigit() else None
APP_PORT = int(os.environ.get("APP_PORT", "8090"))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MEMORY_DIR = os.path.join(BASE_DIR, "memory")
STATE_PATH = os.path.join(MEMORY_DIR, "state.json")
LTM_PATH = os.path.join(MEMORY_DIR, "long_term_memory.json")
DOCS_PATH = os.path.join(MEMORY_DIR, "doc_chunks.json")
TEMP_DOCS_PATH = os.path.join(MEMORY_DIR, "temp_chunks.json")
INBOX_DIR = os.path.join(BASE_DIR, "inbox")

# Ver.6 Phase 3.3：手元2枠未カバー固有名優先 ＋ arXiv/Wikipedia検索クエリ最適化
RESEARCH_MAX_ATTEMPTS = 2
RESEARCH_HTTP_TIMEOUT = 10
RESEARCH_SUMMARY_MIN_LEN = 8
RESEARCH_SUMMARY_MAX_LEN = 85
TEMP_INGEST_MIN_SCORE = 1.50
RESEARCH_USER_AGENT = "SubtractiveCognitiveOS-ResearchLoop/1.0 (local-research-tool)"

# Ver.9.1 スロット聖域分離（Lane 0: 会話KV専用聖域 / Lane 1+: 睡眠・調査・検証の並列裏レーン）
from contextlib import contextmanager

# Ver.10.3: 16GB VRAM (AMD 9060 + YASAKANI) 最適化 — 既定は1スロット全振り（必要時のみ ENGINE_PARALLEL=2 で2枠聖域分離）
_DEFAULT_PARALLEL = "1"
ENGINE_PARALLEL_SLOTS = max(1, int(os.environ.get("ENGINE_PARALLEL") or os.environ.get("YASAKANI_PARALLEL") or _DEFAULT_PARALLEL))
ENGINE_MAX_CTX = max(2048, int(os.environ.get("ENGINE_MAX_CTX") or os.environ.get("YASAKANI_MAX_CTX") or "8192"))
YASAKANI_PARALLEL_SLOTS = ENGINE_PARALLEL_SLOTS
YASAKANI_MAX_CTX = ENGINE_MAX_CTX
SANCTUARY_ACTIVE = ENGINE_PARALLEL_SLOTS >= 2
LLAMA_CHAT_SLOT = LLAMA_ID_SLOT if LLAMA_ID_SLOT is not None else (0 if SANCTUARY_ACTIVE else None)
LLAMA_BG_SLOT = (1 if (LLAMA_CHAT_SLOT == 0) else 0) if SANCTUARY_ACTIVE else None

STATE_LOCK = threading.RLock()
_STATE_REV = 0
_SESSION_EPOCH = 0
_SESSION_TX_LOCK = threading.Lock()
_BG_TX_LOCK = threading.Lock()
_FILE_IO_LOCK = threading.Lock()
_CHAT_LANE_LOCK = threading.Lock()
_BG_LANE_SLOTS = max(1, ENGINE_PARALLEL_SLOTS - 1)
_BG_LANE_SEM = threading.BoundedSemaphore(_BG_LANE_SLOTS)


def _atomic_write_json(path, obj):
    """Ver.8.7 アトミックJSON保存（一時ファイル書き出し→flush→os.replaceで破損・0バイト化を防止）"""
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    tmp_path = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    payload_str = json.dumps(obj, ensure_ascii=False, indent=2)
    with _FILE_IO_LOCK:
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                f.write(payload_str)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass
            os.replace(tmp_path, path)
        finally:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass


_CONCURRENT_EXT_KEYS = (
    "pinned_anchors", "dev_exp_tag",
    "mitsume_ear_enabled", "daytime_append_only", "ephemeral_sticky_notes",
    "question_attempts", "question_flags", "last_rejected_pending",
)


def _merge_list_by_id(base_list, work_list, live_list, id_key="id"):
    """IDキー付きdictリスト（pending_memories等）の3-wayマージ（並行更新ロスト防止）"""
    base_map = {x.get(id_key): x for x in (base_list or []) if isinstance(x, dict) and x.get(id_key)}
    live_map = {x.get(id_key): x for x in (live_list or []) if isinstance(x, dict) and x.get(id_key)}
    work_map = {x.get(id_key): x for x in (work_list or []) if isinstance(x, dict) and x.get(id_key)}
    base_set = set(base_map.keys())
    live_removed = base_set - set(live_map.keys())
    work_removed = base_set - set(work_map.keys())
    merged = []
    seen = set()
    for item in (live_list or []):
        if not isinstance(item, dict):
            continue
        iid = item.get(id_key)
        if not iid or iid in work_removed or iid in seen:
            continue
        if iid in work_map and item == base_map.get(iid):
            merged.append(work_map[iid])
        else:
            merged.append(item)
        seen.add(iid)
    for item in (work_list or []):
        if not isinstance(item, dict):
            continue
        iid = item.get(id_key)
        if not iid or iid in seen or iid in live_removed:
            continue
        merged.append(item)
        seen.add(iid)
    return merged


def _merge_str_list(base_list, work_list, live_list):
    """文字列リスト（questions等）の3-wayマージ"""
    b_set = set(base_list or [])
    l_set = set(live_list or [])
    w_set = set(work_list or [])
    l_removed = b_set - l_set
    w_removed = b_set - w_set
    merged = []
    seen = set()
    for x in (live_list or []):
        if x not in w_removed and x not in seen:
            merged.append(x)
            seen.add(x)
    for x in (work_list or []):
        if x not in l_removed and x not in seen:
            merged.append(x)
            seen.add(x)
    return merged


def _commit_work_state_safe(target_state, work_state, base_snapshot=None, base_rev=None, base_epoch=None):
    """
    Ver.10.3 並行更新ロスト防止コミット:
    - 推論中に履歴リセット/自己紹介やり直し（_SESSION_EPOCH変化）が起きた場合は古いworkを破棄して新セッションを守る。
    - 推論中に別スレッド（裏レーン調査・UI操作）が書き込んだ floor/mode・仮置き・疑問・同期エッジを3-wayマージで保持する。
    """
    global _STATE_REV
    if not isinstance(target_state, dict) or not isinstance(work_state, dict):
        return False
    if base_epoch is not None and _SESSION_EPOCH != base_epoch:
        return False
    if base_snapshot is not None and base_rev is not None and _STATE_REV != base_rev:
        for k in _CONCURRENT_EXT_KEYS:
            live_v = target_state.get(k)
            base_v = base_snapshot.get(k)
            work_v = work_state.get(k)
            if live_v != base_v and work_v == base_v:
                work_state[k] = json.loads(json.dumps(live_v, ensure_ascii=False))
        # affection_axis は推論中に breath/last_stamp_turn が動くため、UI由来の floor/mode 変更をフィールド単位でマージ
        live_aff = target_state.get("affection_axis")
        base_aff = base_snapshot.get("affection_axis") or {}
        if isinstance(live_aff, dict):
            work_aff = work_state.setdefault("affection_axis", {})
            for fk in ("floor", "love_form", "mode"):
                if live_aff.get(fk) != base_aff.get(fk):
                    work_aff[fk] = live_aff.get(fk)
                    if fk == "mode":
                        work_aff["force_edge_stamp"] = True
        # 推論中にUI側が立てた同期イベント・衝突同期を失わない
        for sk in ("staging_sync_event", "pending_conflict_sync"):
            live_sv = str(target_state.get(sk) or "")
            base_sv = str(base_snapshot.get(sk) or "")
            if live_sv and live_sv != base_sv and not work_state.get(sk):
                work_state[sk] = live_sv
        if target_state.get("pending_memories") != base_snapshot.get("pending_memories"):
            work_state["pending_memories"] = _merge_list_by_id(
                base_snapshot.get("pending_memories"),
                work_state.get("pending_memories"),
                target_state.get("pending_memories"),
            )
            work_state["last_grey_count"] = _count_unplaced_pending(work_state)
        if target_state.get("questions") != base_snapshot.get("questions"):
            work_state["questions"] = _merge_str_list(
                base_snapshot.get("questions"),
                work_state.get("questions"),
                target_state.get("questions"),
            )
        if target_state.get("resolved_questions") != base_snapshot.get("resolved_questions"):
            live_rq = list(target_state.get("resolved_questions") or [])
            seen_rq = {r.get("text") if isinstance(r, dict) else str(r) for r in live_rq}
            for r in (work_state.get("resolved_questions") or []):
                rt = r.get("text") if isinstance(r, dict) else str(r)
                if rt not in seen_rq:
                    live_rq.append(r)
                    seen_rq.add(rt)
            work_state["resolved_questions"] = live_rq[-30:]

    for k in list(target_state.keys()):
        if k not in work_state:
            target_state.pop(k, None)
    for k, v in work_state.items():
        target_state[k] = v
    _STATE_REV += 1
    return True


def _restore_state_in_place(target_state, snapshot):
    """互換ラッパ"""
    _commit_work_state_safe(target_state, snapshot)


@contextmanager
def acquire_llm_slot(lane="chat", solo=False):
    """
    Ver.9.1 2レーン聖域スロット制御（全バックエンド共通）:
    - SANCTUARY_ACTIVE (ENGINE_PARALLEL_SLOTS >= 2):
        * lane="chat": 会話KV専用聖域 (_CHAT_LANE_LOCK) を即座に取得（裏レーンに一切ブロックされない）
        * lane="bg"  : 裏レーン専用枠 (_BG_LANE_SEM) を取得（会話KV聖域へ一切干渉しない）
        * solo=True  : 画像ターン等の全枠排他時は固定順序 (_CHAT_LANE_LOCK -> 全 _BG_LANE_SEM) でデッドロックゼロ取得
    - 単一スロット環境 (ENGINE_PARALLEL_SLOTS <= 1):
        * 全呼び出しを _CHAT_LANE_LOCK で安全直列化
    """
    if not SANCTUARY_ACTIVE:
        with _CHAT_LANE_LOCK:
            yield "single"
        return

    if solo:
        with _CHAT_LANE_LOCK:
            for _ in range(_BG_LANE_SLOTS):
                _BG_LANE_SEM.acquire()
            try:
                yield "solo"
            finally:
                for _ in range(_BG_LANE_SLOTS):
                    _BG_LANE_SEM.release()
    elif lane == "bg":
        _BG_LANE_SEM.acquire()
        try:
            yield "bg"
        finally:
            _BG_LANE_SEM.release()
    else:
        with _CHAT_LANE_LOCK:
            yield "chat"

# サッカード（左右強制ペア検索）の閾値（Phase 2.2：精度優先抜粋＋対比左2枠補完＋疑問自動消化）
LEFT_MIN_SCORE = 3.20
LEFT2_COMPLEMENT_MAX_RATIO = 0.50  # 対比質問の補完は1位とのスコア差が大きい（50%未満）場合のみ発動
CLIP_LEN_SINGLE = 520           # 1枠時はチャンク長520字を丸ごと渡す（末尾の数値・パラメータ切り落ち防止）
CLIP_LEN_DUAL = 420             # 2枠時は各枠420字（精度優先・Table 1/3 数値保持）
RIGHT_MIN_SCORE = 1.00
RIGHT_QUERY_BLEND = 0.30        # 右枠クエリへのユーザー質問語ブレンド重み（順張り防止のため控えめ）
RIGHT_LIMIT_BOOST = 1.35        # 右枠の #limit 優先ブースト（裏のブレーキ純度維持）
NREM_MAX_PENDING = 2
SYNONYM_WEIGHT = 0.45

# 物理軸②（資料外飛び出し・ドリフト）の動的パラメータ（Ver.10.3 感情AI化石切除版）
DRIFT_HOME = ring0.DEFAULT_DRIFT_HOME
DRIFT_MIN = ring0.DEFAULT_DRIFT_MIN
DRIFT_MAX = ring0.DEFAULT_DRIFT_CEILING

DEFAULT_PIVOTS = {
    "drift": DRIFT_HOME,
    "phase": "Ver.10.6 (半感情AI・心理オノマトペ3軸＋u0配置KV95%＋2極フィードバック)",
}

DEFAULT_LTM_TEXTS = []

DEFAULT_STATE = {
    "pivots": dict(DEFAULT_PIVOTS),
    "turn_counter": 0,
    "ans": {
        "fatigue": 0.05,
    },
    "pinned_anchors": [],
    "pending_memories": [],
    "session_evidence": [],
    "session_prefix_l0_l1": [],
    "seen_chunk_turns": {},
    "unresolved_thorns": [],
    "last_saccade": {
        "left": None,
        "left2": None,
        "right": None,
        "right_reason": "待機中",
        "drift_terms": [],
        "rescued": False,
        "fallback_promoted": False,
        "synonym_used": [],
        "english_source_mode": False,
    },
    "questions": [],
    "history": [],
    "last_meta": {
        "temperature": 0.56,
        "top_p": 0.86,
        "max_tokens": None,
        "kv_info": "未保存",
        "saccade_summary": "資料未検索",
        "drift_summary": "未照合の飛び出しなし",
        "drift_note": "基準(0.00)",
        "question_note": "待機中",
        "research_note": "待機中",
    },
    "resolved_questions": [],
    "question_attempts": {},
    "question_flags": {},
}

# マルチ付箋（CPU・決定論的・重複OK）の判定ルール
TAG_PATTERNS = {
    "#num": re.compile(
        r"\d+(?:\.\d+)?\s*(?:倍|%|ms|秒|分|時間|GB|MB|KB|kW|V|Hz|件|人|割|点|トークン|tokens|M|B|K|x|X|→|->|/)"
        r"|[<>≦≧=±]|(?<![A-Za-z0-9])\d+(?:\.\d+)?\s*(?:vs|VS)\s*\d+(?:\.\d+)?(?![A-Za-z0-9])"
    ),
    "#limit": re.compile(
        r"ただし|一方|限界|課題|制約|リスク|注意|欠点|弱点|不足|困難|できない|難しい|コスト|負荷|手間|"
        r"副作用|例外|未確認|未検証|劣化|問題|破綻|悪化|断言でき|検証も必要|アブレーション|"
        r"limitations?|caveats?|drawbacks?|shortcomings?|weakness(?:es)?|ablation|however|although|"
        r"future\s+work|threats?\s+to\s+validity|cumbersome|comes\s+at\s+the\s+cost|unhelpful|decrease|over-?fitting|manually\s+write",
        re.IGNORECASE,
    ),
    "#diff": re.compile(
        r"比較|対して|比べ|トレードオフ|メリット|デメリット|違い|差異|対立|拮抗|従来|ベースライン|"
        r"一方で|対照|versus|(?<![A-Za-z])vs(?![A-Za-z])|compared|baseline|outperform|trade[\-\s]?off",
        re.IGNORECASE,
    ),
    "#def": re.compile(
        r"とは|定義|前提|仮定|条件|対象|意味する|指す|構成|仕組み|構造|アーキテクチャ|基準|ルール|仕様|"
        r"目的|手法|方式|環境|使用モデル|提案手法|実験設定|"
        r"definition|assume|premise|architecture|method(?:ology)?|proposed|setup|experimental\s+setting|hyperparameter",
        re.IGNORECASE,
    ),
}

# 論文定番セクション見出しによる自動付箋ブースト
PAPER_LIMIT_HEADING_RE = re.compile(
    r"(?:limitations?|ablation|discussion|shortcoming|threats?\s+to\s+validity|future\s+work|broader\s+impact|ethical|限界|課題|制約|注意|考察|アブレーション)",
    re.IGNORECASE,
)
PAPER_DEF_HEADING_RE = re.compile(
    r"(?:abstract|introduction|method(?:ology)?|materials\s+and\s+methods|architecture|overview|setup|experimental\s+(?:setup|settings?)|implementation|use\s+case|概要|提案手法|実験条件|実験設定|構成)",
    re.IGNORECASE,
)

# 参考文献（References）開始＆付録（Appendix）復帰の独立見出し判定
REFERENCES_HEADING_RE = re.compile(
    r"^(?:#{1,4}\s*)?(?:[0-9]+(?:\.[0-9]+)*[\.．\)）\s]+)?(?:references?|bibliography|works\s+cited|参考文献|引用文献)\s*$",
    re.IGNORECASE,
)
APPENDIX_HEADING_RE = re.compile(
    r"^(?:#{1,4}\s*)?(?:appendix(?:\s+[a-z0-9]+)?|supplementary(?:\s+material)?|付録|補足資料|[A-Z][\.．\s]+(?:appendix|additional|supplementary|ablation|proof|details))\b",
    re.IGNORECASE,
)

# コード・擬似コードブロック検知（Phase 2.1 課題①対策）
LISTING_START_RE = re.compile(r"^(?:Listing|Algorithm|Code)\s+\d+[\.\s:：]", re.IGNORECASE)
CAPTION_START_RE = re.compile(r"^(?:Fig(?:ure)?\.?|Table|Listing|Algorithm)\s+\d+[\.\s:：]", re.IGNORECASE)
PAGE_NOISE_RE = re.compile(
    r"^(?:(?:-\s*)?\d{1,4}(?:\s*-)?|\d{1,3}\s*/\s*\d{1,3}|PLOS\s+ONE(?:\s*\|.*)?|https?://doi\.org/\S+|July\s+\d{1,2},\s+\d{4})$",
    re.IGNORECASE,
)

TECH_SYNONYM_CLUSTERS = tstore.TECH_SYNONYM_CLUSTERS

COMPARE_HEDGE_RE = re.compile(
    r"例えば|たとえば|比較|比べ|予想|かも|かもしれ|一般的|対して|ような|イメージ|仮に|推測|"
    r"可能性|など|とか|といった|王道|従来|ほか|他手法|別の手法|対照|アプローチ",
    re.IGNORECASE,
)

QUESTION_RESOLVED_TAG_RE = re.compile(r"\[?\s*疑問解消\s*[:：]\s*Q?(\d+)\s*\]?", re.IGNORECASE)
USER_RESOLVED_CONFIRM_RE = re.compile(
    r"解消した|解決した|すっきりした|なるほど|理解した|腑に落ちた|納得した|わかった|分かった|クリアになった"
)

# Ver.10.4: 共通辞書・正規化・BM25は timeline_store.py へ一本化（後方互換エイリアス保持）
NUM_TERM_RE = tstore.NUM_TERM_RE
ENTITY_STOPWORDS = tstore.ENTITY_STOPWORDS
QUERY_GENERIC_WORDS = tstore.QUERY_GENERIC_WORDS
ABSTRACT_FOLLOWUP_RE = tstore.ABSTRACT_FOLLOWUP_RE
COMMON_KATAKANA_STOPWORDS = tstore.COMMON_KATAKANA_STOPWORDS
COMMON_ASCII_STOPWORDS = tstore.COMMON_ASCII_STOPWORDS

TOC_HEADER_RE = re.compile(r"^(?:目次|もくじ|table\s+of\s+contents|contents)$", re.IGNORECASE)


norm_nfkc = tstore.norm_nfkc


def clamp(v, lo=0.05, hi=0.95):
    return round(max(lo, min(hi, v)), 3)


def clamp_drift(v):
    return round(max(DRIFT_MIN, min(DRIFT_MAX, float(v))), 2)


def is_english_dominant(text):
    """参照チャンクが英語主体か判定（空白・記号以外の文字のうちASCII英字が50%超ならTrue）"""
    compact = re.sub(r"[\s0-9\.,;:!?\-\(\)\[\]\{\}\"'`/\\|#%+=<>・、。「」『』【】]+", "", norm_nfkc(text))
    if len(compact) < 12:
        return False
    ascii_alpha = sum(1 for ch in compact if ("a" <= ch <= "z") or ("A" <= ch <= "Z"))
    return (ascii_alpha / len(compact)) > 0.50


def is_technical_identifier(term):
    """技術識別子判定：CamelCase / 数字混じり / ハイフン・アンダースコア含み / 2文字以上の全大文字略語"""
    if re.search(r"[\d_\-]", term):
        return True
    if len(term) >= 2 and term.isupper():
        return True
    # 途中に大文字を含むCamelCase（例: DeepSpeed, Hyperpipe は除外せず識別子扱い。先頭のみ大文字は除外）
    if re.search(r"[a-z][A-Z]", term) or re.search(r"[A-Z]{2,}[a-z]", term):
        return True
    return False


# ==============================================================================
# 0. PDFテキスト抽出エンジン自動検出
# ==============================================================================

def detect_pdf_backend():
    for name in ("pypdf", "PyPDF2", "fitz", "pdfplumber", "pdfminer"):
        try:
            __import__(name)
            return name
        except ImportError:
            continue
    if shutil.which("pdftotext"):
        return "pdftotext"
    return None


def extract_text_from_pdf_bytes(pdf_bytes):
    if not pdf_bytes or len(pdf_bytes) < 8:
        raise ValueError("PDFデータが空です")

    for mod_name in ("pypdf", "PyPDF2"):
        try:
            mod = __import__(mod_name)
            reader = mod.PdfReader(io.BytesIO(pdf_bytes))
            pages = []
            for p in reader.pages:
                txt = (p.extract_text() or "").strip()
                if txt:
                    pages.append(txt)
            return "\n\n".join(pages), len(reader.pages), mod_name
        except ImportError:
            continue

    try:
        import fitz  # type: ignore
        doc = fitz.open(stream=pdf_bytes, filetype="pdf")
        pages = []
        for page in doc:
            txt = (page.get_text("text") or "").strip()
            if txt:
                pages.append(txt)
        page_count = len(doc)
        doc.close()
        return "\n\n".join(pages), page_count, "fitz"
    except ImportError:
        pass

    try:
        import pdfplumber  # type: ignore
        with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
            pages = []
            for p in pdf.pages:
                txt = (p.extract_text() or "").strip()
                if txt:
                    pages.append(txt)
            return "\n\n".join(pages), len(pdf.pages), "pdfplumber"
    except ImportError:
        pass

    try:
        from pdfminer.high_level import extract_text as pm_extract  # type: ignore
        txt = (pm_extract(io.BytesIO(pdf_bytes)) or "").strip()
        return txt, max(1, txt.count("\x0c") + 1), "pdfminer"
    except ImportError:
        pass

    if shutil.which("pdftotext"):
        with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as tf:
            tf.write(pdf_bytes)
            tmp_pdf = tf.name
        try:
            out = subprocess.check_output(
                ["pdftotext", tmp_pdf, "-"],
                stderr=subprocess.DEVNULL,
                timeout=60,
            ).decode("utf-8", errors="replace").strip()
            return out, max(1, out.count("\x0c") + 1), "pdftotext"
        finally:
            try:
                os.remove(tmp_pdf)
            except OSError:
                pass

    raise RuntimeError(
        "PDF抽出ライブラリが見つかりません。コマンドプロンプトで `pip install pypdf` を1回実行して再起動するとPDF直接取り込みが有効になります。"
    )


# ==============================================================================
# 1. 論文前処理（コード行見出し除外・改行修復・References範囲カット・#table検知）＋ BM25
# ==============================================================================

def _looks_like_code_line(line):
    """Phase 2.1 課題①対策：コード例・コマンド・擬似コード行を見出し候補から確実に除外する"""
    s = norm_nfkc(line).strip()
    if not s:
        return False
    # 単独整数＋空白（ピリオド・閉じ括弧なし）で始まる行番号コード
    if re.match(r"^\d{1,3}\s+(?:[a-z_#\.‘’'\"\[\{\(]|end\s+(?:if|for|while)|for\s+|if\s+|return\s+|pip\s+|import\s+|from\s+)", s):
        return True
    # コンマ・ピリオド・省略記号始まりや、アンダースコア入り識別子を含むコード断片
    if s.startswith((",", "‘", "'", '"', "{", "}", "[", "]", "#")) or re.match(r"^\.\s*\.\s*\.", s):
        return True
    if "_" in s and len(s) < 60:
        return True
    if any(tok in s for tok in ("+=", "==", "!=", "->")):
        return True
    if "=" in s and re.search(r"[a-z_]+\s*=|=\s*[\[\{'\"‘’\d]|=\s*(?:True|False|None)\b", s):
        return True
    if re.search(r"(?:^|\s)(?:pip\s+install|import\s+\w+|from\s+\w+(?:\.\w+)*\s+import|pipe\.|estimators\s*\+=)|^(?:def|class)\s+\w+\s*[\(:]", s):
        return True
    if re.search(r"[A-Za-z_][A-Za-z0-9_]*\([^)]{0,60}[='\",‘’]", s) or re.search(r"[A-Za-z_][A-Za-z0-9_]*\(\)", s):
        return True
    # 空白なしの1語CamelCaseクラス名（例: MinimumPerformanceConstraint, StandardScaler）
    if " " not in s and re.search(r"[a-z][A-Z]", s) and len(s) >= 8:
        return True
    return False


def _looks_like_table_line(line):
    s = norm_nfkc(line).strip()
    if not s:
        return False
    nums = re.findall(r"\d+(?:\.\d+)?%?", s)
    if "|" in s and len(nums) >= 2:
        return True
    if ("\t" in line or re.search(r"  +", s)) and len(nums) >= 2:
        return True
    if len(nums) >= 4 and "。" not in s and not s.endswith("."):
        return True
    return False


def is_table_chunk(text):
    nt = norm_nfkc(text)
    nums = re.findall(r"\d+(?:\.\d+)?(?:%|倍|ms|GB|MB|x|X)?", nt)
    if len(nums) < 6:
        return False
    lines = [ln for ln in nt.splitlines() if ln.strip()]
    table_lines = sum(1 for ln in lines if _looks_like_table_line(ln))
    if table_lines >= 2:
        return True
    sent_endings = len(re.findall(r"[。！？]|\.\s", nt))
    if sent_endings <= 1 and len(lines) >= 2:
        return True
    return False


def detect_tags(text, heading="", own_h=False):
    nt = norm_nfkc(text)
    tags = []
    for tag, pat in TAG_PATTERNS.items():
        if pat.search(nt):
            tags.append(tag)
    if own_h and heading:
        nh = norm_nfkc(heading)
        if PAPER_LIMIT_HEADING_RE.search(nh) and "#limit" not in tags:
            tags.append("#limit")
        if PAPER_DEF_HEADING_RE.search(nh) and "#def" not in tags:
            tags.append("#def")
    if is_table_chunk(nt) and "#table" not in tags:
        tags.append("#table")
    return tags


_CPU_CACHE_LOCK = threading.Lock()
_DOC_STORE_CACHE = {"key": None, "data": None}
_LTM_STORE_CACHE = {"key": None, "json": None, "conflicts_json": None}

extract_entities = tstore.extract_entities
tokenize_ja = tstore.tokenize_ja
_get_text_tf = tstore._get_text_tf
extract_substantive_words = tstore.extract_substantive_words
has_substantive_overlap = tstore.has_substantive_overlap
find_covered_query_terms = tstore.find_covered_query_terms
expand_tech_synonyms = tstore.expand_tech_synonyms


def _is_heading_line(line, prev_blank=False, prev_ended_sentence=False, next_non_empty=False):
    """
    Phase 2.1 課題①対策：
    - コード行・Listing/Fig/Tableキャプション・単独整数行番号を確実に除外
    - 論文の標準セクション（Use case N—, Materials and methods, Discussion, Hyperpipe setup 等）は
      PDF抽出で空行がなくても直前文末の後に来ていれば確実に拾う
    """
    s = norm_nfkc(line).strip()
    if not s or len(s) > 72:
        return False
    if REFERENCES_HEADING_RE.match(s) or APPENDIX_HEADING_RE.match(s):
        return True
    if _looks_like_code_line(line) or _looks_like_table_line(line) or CAPTION_START_RE.match(s):
        return False
    if s.endswith(("。", "、", ".", ",", ":", "!", "?", "」", "』", "）", ")", ";")) or "。" in s:
        return False
    if re.match(r"^[\-\*・•]\s*", s) or (":" in s and len(s.split(":", 1)[1].strip()) > 0 and not re.match(r"^(?:Existing solutions|Current shortcoming|Major contributions)\b", s, re.IGNORECASE)):
        return False
    if TOC_HEADER_RE.match(s):
        return True
    if re.match(r"^#{1,4}\s+\S+", s):
        return True
    if re.match(r"^[【\[■◆●▼★▷▶]", s):
        return True
    # 章番号見出しは「ピリオドまたは閉じ括弧」または「第N章」を必須にし、コードの単独行番号（"17 pipe..."）を除外
    if re.match(r"^(?:第[0-9一二三四五六七八九十]+[章節項]|[0-9]+(?:\.[0-9]+)*[\.．\)）]\s*)\S+", s):
        return True
    # 英語論文の定番セクション＆Use case見出し（空行なしPDFでも拾う）
    if re.match(
        r"^(?:Abstract|Introduction|Related\s+Work|Background|Materials\s+and\s+methods|Method(?:ology)?|"
        r"Software\s+architecture\b|Architecture|Overview|Experiments?|Experimental\s+Setup|Results?|"
        r"Ablation(?:\s+Study)?|Discussion|Limitations?|Conclusion|Future\s+Work|Author\s+Contributions|"
        r"Example\s+usage|Heart\s+failure\s+data|Hyperpipe\s+setup|Hyperparameter\s+optimization\s+strategies|"
        r"Parallel\s+data\s+streaming|Increasing\s+workflow\s+efficiency|Use\s+case\s+\d+\s*[—\-–:]|"
        r"Existing\s+solutions:|Current\s+shortcoming:|Major\s+contributions\s+of\b)",
        s,
        re.IGNORECASE,
    ):
        return True
    # 短めの無印見出し（ブログ記事やPDFサブ見出し：直前が空行または文末で終わっており、本文が続く場合）
    if (prev_blank or prev_ended_sentence) and next_non_empty and 3 <= len(s) <= 36:
        if not re.search(r"(?:ます|です|した|ない|ある|いる|なる|れる|られる|たい|よう|だ|ね|よ|か|けど|ので|から|って)$", s):
            # 英語文の断片（小文字始まりや前置詞・冠詞終わり）は見出しにしない
            if re.match(r"^[a-z]", s):
                return False
            if re.search(r"\b(?:the|a|an|of|to|in|for|with|and|or|by|on|at|as|is|are|be|from|that|this)$", s, re.IGNORECASE):
                return False
            # PDF文字化けスペース分裂（例: "RESEA RCH ARTICL E"）を除外
            if re.match(r"^[A-Z\s]+$", s) and len(s) >= 6:
                return False
            return True
    return False


def _clean_heading(line):
    return re.sub(r"^#{1,4}\s*", "", line.strip()).strip()


def _normalize_heading_key(text):
    s = norm_nfkc(text).strip()
    s = re.sub(r"^(?:[\-\*・•■◆●▼★▷▶#]+|[0-9]+(?:\.[0-9]+)*[\.．\)）]?)\s*", "", s)
    s = re.sub(r"\s+", "", s).lower()
    return s


def _repair_pdf_paragraph_lines(para_lines):
    if len(para_lines) <= 1:
        return "\n".join(para_lines).strip()

    out = [para_lines[0]]
    for ln in para_lines[1:]:
        prev = out[-1]
        n_prev = norm_nfkc(prev).strip()
        n_cur = norm_nfkc(ln).strip()

        preserve_break = (
            _looks_like_table_line(prev)
            or _looks_like_table_line(ln)
            or _looks_like_code_line(prev)
            or _looks_like_code_line(ln)
            or bool(re.match(r"^[\-\*・•0-9]+[\.．\)）\s]", n_cur))
            or (":" in n_prev and len(n_prev.split(":", 1)[1].strip()) > 0 and len(n_prev) <= 45)
            or (":" in n_cur and len(n_cur.split(":", 1)[1].strip()) > 0 and len(n_cur) <= 45)
            or n_prev.endswith(("。", "！", "？", "!", "?", ":"))
        )
        if preserve_break:
            out.append(ln)
        elif re.search(r"[A-Za-z]-$", prev) and re.match(r"^[A-Za-z]", ln):
            out[-1] = prev[:-1] + ln
        elif re.search(r"[A-Za-z0-9\.,;:\)]$", prev) and re.match(r"^[A-Za-z0-9\(]", ln):
            out[-1] = prev + " " + ln
        else:
            out[-1] = prev + ln
    return "\n".join(out).strip()


def _is_toc_block(heading, own_h, para, all_heading_keys):
    h_norm = norm_nfkc(heading).strip().rstrip(":：")
    if own_h and TOC_HEADER_RE.match(h_norm):
        return True

    lines = [ln.strip() for ln in para.splitlines() if ln.strip()]
    if not lines:
        return False

    first_norm = norm_nfkc(lines[0]).strip().rstrip(":：")
    if TOC_HEADER_RE.match(first_norm):
        return True

    if len(lines) < 2 or not all_heading_keys:
        return False

    matched_lines = 0
    for ln in lines:
        n_ln = norm_nfkc(ln).strip()
        if "。" in n_ln or len(n_ln) > 55:
            continue
        if ":" in n_ln and len(n_ln.split(":", 1)[1].strip()) > 0:
            continue
        lk = _normalize_heading_key(n_ln)
        if len(lk) < 2:
            continue
        if lk in all_heading_keys:
            matched_lines += 1
            continue
        for hk in all_heading_keys:
            if len(hk) >= 3 and (lk in hk or hk in lk):
                shorter, longer = (lk, hk) if len(lk) <= len(hk) else (hk, lk)
                if len(shorter) / max(1, len(longer)) >= 0.65:
                    matched_lines += 1
                    break

    return matched_lines >= 2 and (matched_lines / len(lines)) >= 0.40


def _split_long_paragraph(para, max_len=520):
    if len(para) <= max_len:
        return [para]
    parts = []
    buf = ""
    for sent in re.split(r"(?<=[。！？\n])|(?<=\.\s)", para):
        if not sent:
            continue
        if len(buf) + len(sent) > max_len and buf:
            parts.append(buf.strip())
            buf = sent
        else:
            buf += sent
    if buf.strip():
        parts.append(buf.strip())
    return parts or [para]


def chunk_document_with_headings(title, raw_text, doc_id=None, skip_references=True):
    """
    Phase 2.1：
    - ページヘッダ／フッタ・繰り返しランニングヘッダを除去
    - コード行＆Listing/Algorithmブロックでの見出し乗っ取りを完全に防止
    - 独立見出し行の References〜Appendix 範囲のみスキップ（Appendix 以降は保持）
    - 見出し自己照合による目次除外 ＋ 520文字チャンク ＋ #table 検知
    """
    doc_id = doc_id or f"doc_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}"
    doc_title = (title or "無題の資料").strip()
    cleaned_raw = raw_text.replace("\r\n", "\n").replace("\r", "\n").replace("\x0c", "\n\n")
    lines = cleaned_raw.split("\n")

    # 3回以上同じ内容で出現する短いランニングヘッダ行を自動検出して除去（PLOS ONE の各頁ヘッダ対策）
    line_freq = Counter(norm_nfkc(ln).strip() for ln in lines if 6 <= len(ln.strip()) <= 95)
    running_headers = {
        txt for txt, cnt in line_freq.items()
        if cnt >= 3 and not _looks_like_code_line(txt) and not re.search(r"[。！？]$", txt)
    }

    current_heading = doc_title
    has_own_heading = False
    para_buf = []
    raw_blocks = []
    in_references = False
    in_code_listing = False
    ref_skipped_lines = 0
    appendix_rescued = False
    code_headings_blocked = 0

    def flush_para():
        if para_buf:
            joined = _repair_pdf_paragraph_lines(para_buf)
            if len(joined) >= 10:
                raw_blocks.append((current_heading, has_own_heading, joined))
            para_buf.clear()

    total_lines = len(lines)
    prev_non_empty = ""
    for i, ln in enumerate(lines):
        stripped = ln.strip()
        n_stripped = norm_nfkc(stripped)

        if not stripped:
            flush_para()
            continue

        if PAGE_NOISE_RE.match(n_stripped) or n_stripped in running_headers:
            continue

        prev_blank = (i == 0) or (not lines[i - 1].strip())
        prev_ended_sentence = bool(
            not prev_non_empty
            or re.search(r"[。！？\.!\?\]\)]$", norm_nfkc(prev_non_empty).strip())
            or _looks_like_code_line(prev_non_empty)
        )
        next_non_empty = False
        for j in range(i + 1, min(total_lines, i + 3)):
            if lines[j].strip():
                next_non_empty = True
                break

        # References 開始 / Appendix 復帰
        if skip_references and REFERENCES_HEADING_RE.match(n_stripped):
            flush_para()
            in_references = True
            in_code_listing = False
            ref_skipped_lines += 1
            prev_non_empty = stripped
            continue

        if in_references:
            if APPENDIX_HEADING_RE.match(n_stripped):
                in_references = False
                appendix_rescued = True
                current_heading = _clean_heading(stripped)
                has_own_heading = True
                prev_non_empty = stripped
                continue
            ref_skipped_lines += 1
            prev_non_empty = stripped
            continue

        # Listing / Algorithm コードブロック開始検知
        if LISTING_START_RE.match(n_stripped):
            flush_para()
            in_code_listing = True
            para_buf.append(stripped)
            prev_non_empty = stripped
            continue

        # コードブロック内にいる場合：明確なセクション見出しが来たら最優先で抜ける
        if in_code_listing:
            if _is_heading_line(stripped, prev_blank=True, prev_ended_sentence=True, next_non_empty=next_non_empty):
                flush_para()
                in_code_listing = False
            elif _looks_like_code_line(stripped) or re.match(r"^\d{1,3}\b", n_stripped):
                code_headings_blocked += 1
                para_buf.append(stripped)
                prev_non_empty = stripped
                continue
            elif (
                re.match(r"^(?:Setup|Results|Discussion|Conclusion)\.", n_stripped)
                or (len(n_stripped) >= 48 and " " in n_stripped and not _looks_like_code_line(stripped))
            ):
                flush_para()
                in_code_listing = False
            else:
                para_buf.append(stripped)
                prev_non_empty = stripped
                continue

        # 通常のコード行が見出しを名乗るのを防止
        if _looks_like_code_line(stripped):
            code_headings_blocked += 1
            para_buf.append(stripped)
            prev_non_empty = stripped
            continue

        if _is_heading_line(
            stripped,
            prev_blank=prev_blank,
            prev_ended_sentence=prev_ended_sentence,
            next_non_empty=next_non_empty,
        ):
            flush_para()
            current_heading = _clean_heading(stripped)
            has_own_heading = True
            prev_non_empty = stripped
            continue

        # 英語論文の "Setup." / "Results." で始まる段落は自然に区切りを入れる
        if re.match(r"^(?:Setup|Results)\.\s+", n_stripped):
            flush_para()

        para_buf.append(stripped)
        prev_non_empty = stripped
    flush_para()

    all_heading_keys = set()
    for heading, own_h, _ in raw_blocks:
        if own_h and not TOC_HEADER_RE.match(norm_nfkc(heading).strip().rstrip(":：")):
            hk = _normalize_heading_key(heading)
            if len(hk) >= 2:
                all_heading_keys.add(hk)

    PAPER_BOILERPLATE_RE = re.compile(
        r"(?:Creative\s+Commons\s+Attribution\s+License|Competing\s+interests:|"
        r"Data\s+Availability\s+Statement:|Peer\s+Review\s+History:|"
        r"The\s+funders\s+had\s+no\s+role\s+in\s+study\s+design)",
        re.IGNORECASE,
    )

    chunks = []
    toc_excluded = 0
    table_flagged = 0
    idx = 0
    for heading, own_h, para in raw_blocks:
        if _is_toc_block(heading, own_h, para, all_heading_keys):
            toc_excluded += 1
            continue
        if re.match(r"^(?:RESEA\s*RCH|RESEARCH\s+ARTICLE|OPEN\s+ACCESS|Author\s+Contributions)$", norm_nfkc(heading).strip(), re.IGNORECASE):
            continue
        for piece in _split_long_paragraph(para, max_len=520):
            if PAPER_BOILERPLATE_RE.search(norm_nfkc(piece)):
                continue
            idx += 1
            tags = detect_tags(piece, heading=heading, own_h=own_h)
            if "#table" in tags:
                table_flagged += 1
            local_text = f"{heading} {piece}" if own_h else piece
            chunks.append({
                "id": f"{doc_id}_c{idx}",
                "doc_id": doc_id,
                "doc_title": doc_title,
                "heading": heading,
                "has_own_heading": own_h,
                "index": idx,
                "text": piece,
                "tags": tags,
                "entities": extract_entities(local_text),
                "body_entities": extract_entities(piece),
            })

    stats = {
        "toc_excluded": toc_excluded,
        "ref_skipped_lines": ref_skipped_lines,
        "appendix_rescued": appendix_rescued,
        "table_flagged": table_flagged,
        "code_headings_blocked": code_headings_blocked,
    }
    return doc_id, chunks, stats


def load_doc_store():
    os.makedirs(MEMORY_DIR, exist_ok=True)
    if os.path.exists(DOCS_PATH):
        try:
            st_f = os.stat(DOCS_PATH)
            ckey = (os.path.abspath(DOCS_PATH), st_f.st_mtime_ns, st_f.st_size)
            with _CPU_CACHE_LOCK:
                if _DOC_STORE_CACHE["key"] == ckey and _DOC_STORE_CACHE["data"] is not None:
                    d = _DOC_STORE_CACHE["data"]
                    return {"version": d["version"], "docs": list(d["docs"]), "chunks": list(d["chunks"])}
        except OSError:
            ckey = None
        with open(DOCS_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        normalized = {
            "version": data.get("version", 1),
            "docs": data.get("docs", []),
            "chunks": data.get("chunks", []),
        }
        if ckey is not None:
            with _CPU_CACHE_LOCK:
                _DOC_STORE_CACHE["key"] = ckey
                _DOC_STORE_CACHE["data"] = normalized
        return {"version": normalized["version"], "docs": list(normalized["docs"]), "chunks": list(normalized["chunks"])}
    return {"version": 1, "docs": [], "chunks": []}


def save_doc_store(store):
    store["updated_at"] = datetime.now().isoformat(timespec="seconds")
    _atomic_write_json(DOCS_PATH, store)
    with _CPU_CACHE_LOCK:
        _DOC_STORE_CACHE["key"] = None
        _DOC_STORE_CACHE["data"] = None
    tstore.clear_bm25_cache()


def ingest_document(title, raw_text, skip_references=True, source_note=""):
    raw_text = (raw_text or "").strip()
    if len(raw_text) < 12:
        raise ValueError("取り込むテキストが短すぎます（12文字以上必要です）")
    store = load_doc_store()
    doc_id, new_chunks, stats = chunk_document_with_headings(
        title, raw_text, skip_references=skip_references
    )
    if not new_chunks:
        raise ValueError("有効なチャンクを抽出できませんでした")
    own_h_count = len({c["heading"] for c in new_chunks if c.get("has_own_heading")})
    clean_title = (title or "無題の資料").strip()
    store["docs"].append({
        "doc_id": doc_id,
        "title": clean_title,
        "chunk_count": len(new_chunks),
        "heading_count": own_h_count,
        "toc_excluded": stats["toc_excluded"],
        "ref_skipped_lines": stats["ref_skipped_lines"],
        "appendix_rescued": stats["appendix_rescued"],
        "table_flagged": stats["table_flagged"],
        "source_note": source_note,
        "created_at": datetime.now().isoformat(timespec="seconds"),
    })
    store["chunks"].extend(new_chunks)
    save_doc_store(store)

    extras = [f"チャンク {len(new_chunks)} 件", f"見出し {own_h_count} 種"]
    if stats["toc_excluded"]:
        extras.append(f"目次除外 {stats['toc_excluded']} 件")
    if stats["ref_skipped_lines"]:
        app_txt = "（Appendix保持）" if stats["appendix_rescued"] else ""
        extras.append(f"参考文献スキップ {stats['ref_skipped_lines']} 行{app_txt}")
    if stats["table_flagged"]:
        extras.append(f"表注意(#table) {stats['table_flagged']} 件")
    if source_note:
        extras.append(source_note)

    return {
        "message": f"資料『{clean_title}』を取り込みました（{' / '.join(extras)}）",
        "doc_id": doc_id,
        "chunk_count": len(new_chunks),
        "stats": stats,
        "state": get_ui_state_payload(STATE),
    }


def ingest_pdf_document(filename, data_base64, title="", skip_references=True):
    if not data_base64:
        raise ValueError("ファイルデータが空です")
    b64_clean = data_base64.split(",", 1)[-1].strip()
    try:
        raw_bytes = base64.b64decode(b64_clean)
    except Exception as e:
        raise ValueError(f"ファイルのデコードに失敗しました: {e}")

    fname = (filename or "uploaded.pdf").strip()
    doc_title = (title or os.path.splitext(fname)[0] or "無題のPDF").strip()
    ext = os.path.splitext(fname)[1].lower()

    if ext in (".txt", ".md"):
        try:
            text = raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            text = raw_bytes.decode("cp932", errors="replace")
        return ingest_document(doc_title, text, skip_references=skip_references, source_note=f"ファイル読込:{ext}")

    extracted_text, page_count, backend = extract_text_from_pdf_bytes(raw_bytes)
    if len(extracted_text.strip()) < 12:
        raise ValueError(
            f"PDF（{page_count}ページ）からテキストを抽出できませんでした。画像スキャンPDFの場合はOCR済みPDFまたはテキスト貼り付けをご利用ください。"
        )
    return ingest_document(
        doc_title,
        extracted_text,
        skip_references=skip_references,
        source_note=f"PDF {page_count}頁/{backend}",
    )


def delete_document(doc_id=None, clear_all=False):
    store = load_doc_store()
    if clear_all:
        store["docs"] = []
        store["chunks"] = []
    elif doc_id:
        store["docs"] = [d for d in store["docs"] if d.get("doc_id") != doc_id]
        store["chunks"] = [c for c in store["chunks"] if c.get("doc_id") != doc_id]
    else:
        raise ValueError("削除対象の資料が指定されていません")
    save_doc_store(store)
    STATE["seen_chunk_turns"] = {}
    save_state(STATE)
    return {"message": "資料ストアを更新しました", "state": get_ui_state_payload(STATE)}


# ==============================================================================
# 1.5. 汎用ハルシネーション遮断3重ゲート（ingest_gate.py）＆共通BM25（timeline_store.py）委譲
# ==============================================================================

RESEARCH_REFUSAL_RE = igate.RESEARCH_REFUSAL_RE
sanitize_external_text = igate.sanitize_external_text
load_temp_doc_store = igate.load_temp_doc_store
save_temp_doc_store = igate.save_temp_doc_store
purge_temp_doc_store = igate.purge_temp_doc_store
ingest_temp_document = igate.ingest_temp_document
validate_research_summary = igate.validate_research_summary
handle_research_question = igate.handle_research_question
verify_external_text_with_three_gates = igate.verify_external_text_with_three_gates

_bm25_chunk_text = tstore._bm25_chunk_text
compute_bm25_scores = tstore.compute_bm25_scores


def _build_left_query_with_rescue(st, user_text):
    clean_u = norm_nfkc(user_text).strip()
    direct_sub = extract_substantive_words(clean_u)
    if direct_sub:
        return clean_u, False

    if not (len(clean_u) <= 45 and ABSTRACT_FOLLOWUP_RE.search(clean_u)):
        return clean_u, False

    last_sac = st.get("last_saccade") or {}
    last_left = last_sac.get("left")

    rescue_terms = []
    if last_left:
        prev_ents = extract_entities(
            (last_left.get("heading", "") + " " + last_left.get("text", "")[:160])
        )
        for e in prev_ents:
            el = e.lower()
            if el not in QUERY_GENERIC_WORDS and el not in [r.lower() for r in rescue_terms]:
                rescue_terms.append(e)
            if len(rescue_terms) >= 4:
                break

    if not rescue_terms:
        prev_users = [h.get("display", "") for h in st.get("history", []) if h.get("role") == "user"]
        if prev_users:
            for e in extract_entities(prev_users[-1][:140]):
                el = e.lower()
                if el not in QUERY_GENERIC_WORDS and el not in [r.lower() for r in rescue_terms]:
                    rescue_terms.append(e)
                if len(rescue_terms) >= 4:
                    break

    if not rescue_terms:
        return clean_u, False

    return f"{clean_u} {' '.join(rescue_terms)}", True


def run_pre_saccade(st, user_text):
    """
    Ver.6 Phase 2.1 発話前・先回りサッカード：
    - 左1枠に加え、厳格3条件（別見出し・1位比70%以上・新規論点カバー）を満たすときだけ左2枠を発動（2枠時は各200字へ圧縮）
    - 右枠は「左枠固有語(1.0)＋ユーザー質問語・同義語(0.30)」で検索し、左枠と同一見出しを除外＆#limit優先(1.35)でブレーキ純度を維持
    - 参照チャンクの英語主体判定を返却（脱線検知の英語モード連動用）
    """
    store = load_doc_store()
    chunks = store.get("chunks", [])
    if not chunks:
        return {
            "left": None,
            "left2": None,
            "right": None,
            "right_reason": "資料未登録",
            "prompt_block": "",
            "summary": "資料未登録（サッカード待機）",
            "rescued": False,
            "fallback_promoted": False,
            "synonym_used": [],
            "english_source_mode": False,
        }

    drift = float((st.get("pivots") or {}).get("drift", DRIFT_HOME) or 0.0)

    tag_boost = {"#num": 1.0, "#def": 1.0, "#limit": 1.0, "#diff": 1.0, "#table": 1.0}
    for _st_tag, _st_b in ring0.get_style_saccade_boost(st).items():
        if _st_tag in tag_boost:
            tag_boost[_st_tag] = max(0.85, tag_boost[_st_tag] + _st_b)
    if drift > 0.5:
        extra_d = min(0.25, (drift - 0.5) * 0.16)
        tag_boost["#limit"] += extra_d
        tag_boost["#def"] += extra_d * 0.7

    ask_enum = ring0.wants_memory_enumeration(user_text)
    left_query, rescued = _build_left_query_with_rescue(st, user_text)
    q_substantive = extract_substantive_words(left_query)
    q_ltm_terms = ring0.extract_ltm_subject_terms(left_query)
    q_single_nouns = {w for w in q_ltm_terms if len(w) == 1 and w in ring0.LTM_SINGLE_CHAR_NOUNS}
    syn_terms, syn_clusters = expand_tech_synonyms(left_query)
    cat_terms, cat_clusters = ring0.expand_ltm_category_terms(left_query)
    if cat_terms:
        seen_st = {t.lower() for t in syn_terms}
        for ct in cat_terms:
            if ct.lower() not in seen_st:
                syn_terms.append(ct)
                seen_st.add(ct.lower())
        syn_clusters = list(syn_clusters) + [cc for cc in cat_clusters if cc not in syn_clusters]
    syn_substantive = extract_substantive_words(" ".join(syn_terms)) if syn_terms else set()
    cat_sub = ring0.extract_ltm_subject_terms(" ".join(cat_terms)) if cat_terms else set()
    all_q_terms = q_substantive | syn_substantive

    if not q_substantive and not syn_substantive and not q_single_nouns:
        return {
            "left": None,
            "left2": None,
            "extra_lefts": [],
            "right": None,
            "right_reason": "実質語なし（雑談ガード）",
            "prompt_block": "",
            "summary": "関連資料ヒットなし（通常対話・雑談ガード）",
            "rescued": False,
            "fallback_promoted": False,
            "synonym_used": [],
            "english_source_mode": False,
        }

    base_scores = compute_bm25_scores(left_query, chunks, include_title=False)
    syn_scores = (
        compute_bm25_scores(" ".join(syn_terms), chunks, include_title=False)
        if syn_terms
        else [0.0] * len(chunks)
    )

    _max_tb = max(tag_boost.values()) if tag_boost else 1.0
    _left_pre_floor = (LEFT_MIN_SCORE * 0.45) / max(1.0, _max_tb)
    _syn_w = 0.60 if cat_terms else SYNONYM_WEIGHT
    scored_left = []
    for idx, c in enumerate(chunks):
        sc = base_scores[idx] + syn_scores[idx] * _syn_w
        if sc < _left_pre_floor:
            continue
        own_h = c.get("has_own_heading")
        if own_h is None:
            own_h = bool(c.get("heading") and c.get("heading") != c.get("doc_title"))
        c_local = f"{c.get('heading', '')} {c.get('text', '')}" if own_h else c.get("text", "")
        c_sub = extract_substantive_words(c_local)

        direct_ok = has_substantive_overlap(q_substantive, c_sub)
        if not direct_ok and q_single_nouns:
            c_ltm = ring0.extract_ltm_subject_terms(c_local)
            if q_single_nouns & c_ltm:
                direct_ok = True
        syn_hit_count = 0
        cat_ok = False
        if not direct_ok:
            if syn_substantive:
                for sw in syn_substantive:
                    if any(sw in cw or cw in sw for cw in c_sub):
                        syn_hit_count += 1
            if cat_sub and sc >= LEFT_MIN_SCORE:
                c_ltm = ring0.extract_ltm_subject_terms(c_local)
                if cat_sub & c_ltm:
                    cat_ok = True
        if not direct_ok and not cat_ok and not (syn_hit_count >= 2 and sc >= LEFT_MIN_SCORE):
            continue

        mult = 1.0
        for t in c.get("tags", []):
            mult = max(mult, tag_boost.get(t, 1.0))
        # コード例だけのチャンクより、文章で解説している本文チャンクを優先
        c_lines = [ln for ln in c.get("text", "").splitlines() if ln.strip()]
        if c_lines and (sum(1 for ln in c_lines if _looks_like_code_line(ln)) / len(c_lines)) >= 0.45:
            mult *= 0.72
        scored_left.append((round(sc * mult, 4), c, not direct_ok, c_sub))
    scored_left.sort(key=lambda x: x[0], reverse=True)

    if not scored_left or scored_left[0][0] < LEFT_MIN_SCORE:
        return {
            "left": None,
            "left2": None,
            "right": None,
            "right_reason": "閾値未満/実質語不一致（雑談ガード）",
            "prompt_block": "",
            "summary": "関連資料ヒットなし（通常対話）",
            "rescued": rescued,
            "fallback_promoted": False,
            "synonym_used": [],
            "english_source_mode": False,
        }

    left_score, left_chunk, via_synonym, left1_sub = scored_left[0]

    # Phase 2.1 条件付き左2枠（3条件：別見出し・閾値超・1位に無い新規論点語をカバー）
    # ユーザー質問の「直接実質語（q_substantive）」の未カバー語を最優先に探索し、2論点質問の取りこぼしを防ぐ
    left2_chunk = None
    left2_score = 0.0
    left2_new_terms = []
    covered_direct_l1 = find_covered_query_terms(q_substantive, left1_sub)
    uncovered_direct = q_substantive - covered_direct_l1
    # 英語文字を含む直接語（Lasso, Chicco 等）は特に強い論点核。未カバーの直接語があるときだけ左2枠を検討
    target_uncovered = uncovered_direct if uncovered_direct else (all_q_terms - find_covered_query_terms(all_q_terms, left1_sub))

    if target_uncovered:
        # 直接語に未カバーがある場合は65%以上、展開語のみ未カバーの場合は厳しく75%以上を要求
        min_ratio = 0.65 if uncovered_direct else 0.75
        min_l2_score = max(LEFT_MIN_SCORE, left_score * min_ratio)
        l2_candidates = []
        for cand_score, cand_c, _, cand_sub in scored_left[1:]:
            if cand_score < min_l2_score:
                break
            if cand_c.get("id") == left_chunk.get("id"):
                continue
            if cand_c.get("heading") == left_chunk.get("heading"):
                continue
            newly_direct = find_covered_query_terms(uncovered_direct, cand_sub) if uncovered_direct else set()
            newly_any = newly_direct if uncovered_direct else find_covered_query_terms(target_uncovered, cand_sub)
            if newly_any:
                # 新規カバー語数（特に直接語）が多いチャンクを優先
                l2_candidates.append((len(newly_direct), len(newly_any), cand_score, cand_c, sorted(newly_any)[:3]))
        if l2_candidates:
            l2_candidates.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
            _, _, left2_score, left2_chunk, left2_new_terms = l2_candidates[0]

    # Phase 2.2 対比質問での左2枠補完（ぐろっく君検品の厳格条件を反映）：
    # 1) 通常の左2枠が未発動であること
    # 2) 未カバーの直接実質語のうち「質問文の前半62%（主題側）に出現した英字固有名（len>=4）」に限定
    # 3) 通常ランキングでは1位スコアの50%未満しか取れていなかった（稀少語偏りで埋もれた）場合のみ発動
    # 4) 補完対象語が本文・独自見出しに直接出現し、補完スコア >= LEFT_MIN_SCORE の別見出しチャンクを採用
    left2_complemented = False
    if not left2_chunk and uncovered_direct:
        clean_q_norm = norm_nfkc(user_text).strip()
        front_half = clean_q_norm[: max(18, int(len(clean_q_norm) * 0.62))].lower()
        front_en_terms = [
            w for w in sorted(uncovered_direct)
            if len(w) >= 4
            and re.search(r"[a-z]", w)
            and w in front_half
            and w not in COMMON_ASCII_STOPWORDS
        ]
        if front_en_terms:
            best_orig_for_front = 0.0
            for cand_score, cand_c, _, cand_sub in scored_left[1:]:
                if cand_c.get("heading") == left_chunk.get("heading"):
                    continue
                if find_covered_query_terms(set(front_en_terms), cand_sub):
                    best_orig_for_front = max(best_orig_for_front, cand_score)
                    break
            if best_orig_for_front < left_score * LEFT2_COMPLEMENT_MAX_RATIO:
                comp_query = " ".join(front_en_terms[:3])
                comp_scores = compute_bm25_scores(comp_query, chunks, include_title=False)
                comp_ranked = []
                for idx_c, c in enumerate(chunks):
                    if c.get("id") == left_chunk.get("id") or c.get("heading") == left_chunk.get("heading"):
                        continue
                    cs = comp_scores[idx_c]
                    if cs < LEFT_MIN_SCORE:
                        continue
                    own_h = c.get("has_own_heading")
                    if own_h is None:
                        own_h = bool(c.get("heading") and c.get("heading") != c.get("doc_title"))
                    c_local = f"{c.get('heading', '')} {c.get('text', '')}" if own_h else c.get("text", "")
                    c_sub = extract_substantive_words(c_local)
                    hit_terms = find_covered_query_terms(set(front_en_terms), c_sub)
                    if not hit_terms:
                        continue
                    c_lines = [ln for ln in c.get("text", "").splitlines() if ln.strip()]
                    code_pen = 0.72 if (c_lines and (sum(1 for ln in c_lines if _looks_like_code_line(ln)) / len(c_lines)) >= 0.45) else 1.0
                    def_bonus = 1.15 if "#def" in c.get("tags", []) else 1.0
                    comp_ranked.append((len(hit_terms), round(cs * code_pen * def_bonus, 4), c, sorted(hit_terms)[:3]))
                if comp_ranked:
                    comp_ranked.sort(key=lambda x: (x[0], x[1]), reverse=True)
                    _, left2_score, left2_chunk, left2_new_terms = comp_ranked[0]
                    left2_complemented = True

    # Ver.9.6.2 数え上げ質問（いくつ/何日/全部で 等）時のみ、別見出しの上位チャンクを最大4枠(left+left2+extra2)へ動的拡張
    extra_lefts = []
    if ask_enum:
        enum_floor = max(LEFT_MIN_SCORE, left_score * 0.45)
        used_ids_e = {left_chunk.get("id")}
        used_hd_e = {left_chunk.get("heading")}
        if left2_chunk:
            used_ids_e.add(left2_chunk.get("id"))
            used_hd_e.add(left2_chunk.get("heading"))
        for cand_score, cand_c, _, _ in scored_left[1:]:
            if cand_score < enum_floor:
                break
            if cand_c.get("id") in used_ids_e or cand_c.get("heading") in used_hd_e:
                continue
            used_ids_e.add(cand_c.get("id"))
            used_hd_e.add(cand_c.get("heading"))
            if not left2_chunk:
                left2_chunk = cand_c
                left2_score = cand_score
                left2_new_terms = ["数え上げ"]
            else:
                extra_lefts.append((cand_score, cand_c))
                if len(extra_lefts) >= 2:
                    break

    # 右枠（裏のブレーキ）：左枠(1/2)の固有語(1.0) ＋ ユーザー質問実質語＆同義語(0.30)
    left_own_h = left_chunk.get("has_own_heading")
    if left_own_h is None:
        left_own_h = bool(left_chunk.get("heading") and left_chunk.get("heading") != left_chunk.get("doc_title"))
    left_local = f"{left_chunk.get('heading', '')} {left_chunk.get('text', '')}" if left_own_h else left_chunk.get("text", "")
    left_entities = extract_entities(left_local)
    if left2_chunk:
        l2_ents = extract_entities(f"{left2_chunk.get('heading', '')} {left2_chunk.get('text', '')}")
        seen_le = {e.lower() for e in left_entities}
        for e in l2_ents[:6]:
            if e.lower() not in seen_le:
                left_entities.append(e)
                seen_le.add(e.lower())

    left_ent_low = {e.lower() for e in left_entities}
    excluded_ids = {left_chunk.get("id")}
    excluded_headings = {left_chunk.get("heading")}
    if left2_chunk:
        excluded_ids.add(left2_chunk.get("id"))
        excluded_headings.add(left2_chunk.get("heading"))
    for _, ex_c in extra_lefts:
        excluded_ids.add(ex_c.get("id"))
        excluded_headings.add(ex_c.get("heading"))

    brake_tags = {"#def", "#limit"}
    if tag_boost["#diff"] > 1.0:
        brake_tags.add("#diff")

    # 急所2対策：左枠と別見出しのチャンクのみを右枠候補にする（Ver.10.2: 全チャンクBM25転置インデックス再利用＋事前抽出entities活用）
    right_cand_pairs = [
        (c_i, c) for c_i, c in enumerate(chunks)
        if c.get("id") not in excluded_ids
        and c.get("heading") not in excluded_headings
        and (set(c.get("tags", [])) & brake_tags)
    ]

    right_chunk = None
    right_score = 0.0
    shared_ents = []
    right_reason = "該当する前提・限界チャンクなし（空許容）"

    if right_cand_pairs and left_entities:
        right_entity_query = " ".join(left_entities[:12])
        r_ent_scores_all = compute_bm25_scores(right_entity_query, chunks, include_title=False)
        q_blend_text = " ".join(sorted(q_substantive | syn_substantive))
        r_q_scores_all = (
            compute_bm25_scores(q_blend_text, chunks, include_title=False)
            if q_blend_text
            else [0.0] * len(chunks)
        )
        _r_pre_floor = RIGHT_MIN_SCORE / (RIGHT_LIMIT_BOOST * max(1.0, _max_tb))

        ranked_right = []
        for c_i, rc in right_cand_pairs:
            base_s = r_ent_scores_all[c_i] + r_q_scores_all[c_i] * RIGHT_QUERY_BLEND
            if base_s < _r_pre_floor:
                continue
            r_ents = rc.get("entities")
            if r_ents is None:
                r_own_h = rc.get("has_own_heading")
                if r_own_h is None:
                    r_own_h = bool(rc.get("heading") and rc.get("heading") != rc.get("doc_title"))
                r_local = f"{rc.get('heading', '')} {rc.get('text', '')}" if r_own_h else rc.get("text", "")
                r_ents = extract_entities(r_local)
            overlap = [e for e in r_ents if e.lower() in left_ent_low]
            if not overlap:
                continue
            # #limit を #def より強く優先（裏のブレーキ純度維持）
            limit_bonus = RIGHT_LIMIT_BOOST if "#limit" in rc.get("tags", []) else 1.0
            tag_m = 1.0
            for t in rc.get("tags", []):
                if t in brake_tags:
                    tag_m = max(tag_m, tag_boost.get(t, 1.0))
            final_s = round(base_s * limit_bonus * tag_m, 4)
            ranked_right.append((final_s, rc, overlap))
        ranked_right.sort(key=lambda x: x[0], reverse=True)

        if ranked_right and ranked_right[0][0] >= RIGHT_MIN_SCORE:
            right_score, right_chunk, shared_ents = ranked_right[0]
            right_reason = f"共通語({', '.join(shared_ents[:3])})でペア取得"
        else:
            right_reason = "閾値未満のため右枠を空に維持（ノイズ防止）"

    fallback_promoted = bool(
        right_chunk and not left2_chunk and left_score < 5.0 and right_score >= left_score * 2.0
    )
    # 英語主体資料かどうかの自動判定（脱線検知の英語モード連動）
    ref_texts = [left_chunk["text"]]
    if left2_chunk:
        ref_texts.append(left2_chunk["text"])
    if right_chunk:
        ref_texts.append(right_chunk["text"])
    english_source_mode = is_english_dominant(" ".join(ref_texts))

    # Phase 2.2 / Ver.9.6.2 抜粋幅：1枠520字・2枠420字・数え上げ多枠340字
    clip_len = 340 if extra_lefts else (CLIP_LEN_DUAL if left2_chunk else CLIP_LEN_SINGLE)

    # Ver.10.3 既読ポインタ（append-only会話中、未折畳みの履歴窓にすでに原文がある同一チャンクは1行参照へ圧縮しKV寿命を伸ばす）
    use_seen_ptr = bool(st.get("daytime_append_only", True)) and (not bool(st.get("ephemeral_sticky_notes", False)))
    folded_turns = int(st.get("photon_fold_idx", 0) or 0) // 2
    seen_map = st.get("seen_chunk_turns") if (use_seen_ptr and isinstance(st.get("seen_chunk_turns"), dict)) else {}
    seen_ptr_hits = 0

    def _fmt_ev(ch, c_len):
        nonlocal seen_ptr_hits
        cid = ch.get("id")
        if cid and cid in seen_map:
            info = seen_map[cid]
            t_first = int(info.get("turn", 0) or 0) if isinstance(info, dict) else int(info or 0)
            if t_first > folded_turns:
                seen_ptr_hits += 1
                return f"・[既読参照: T{t_first}の手元資料『{ch['heading']}』と同じ]"
        return f"・[{ch['heading']}] {ch['text'][:c_len]}"

    # 因果時系列整列：日付付きチャンクが複数ある場合は古い日付→新しい日付へ並べ、最新事実を末尾へ置く（無日付PDFは元の関連度順を維持）
    ev_lines = []
    if fallback_promoted:
        ev_lines.append(_fmt_ev(right_chunk, CLIP_LEN_SINGLE))
        ev_lines.append(_fmt_ev(left_chunk, 320))
        summary = (
            f"左(弱): {left_chunk['heading']}({left_score:.1f}) ⇔ "
            f"右(本命昇格): {right_chunk['heading']}({right_score:.1f}) [{right_reason}]"
        )
    else:
        if left2_chunk:
            ev_lines.append(_fmt_ev(left_chunk, clip_len))
            ev_lines.append(_fmt_ev(left2_chunk, clip_len))
            left_sum = f"左1: {left_chunk['heading']}({left_score:.1f}) ＋ 左2: {left2_chunk['heading']}({left2_score:.1f})"
            for ex_i, (ex_sc, ex_c) in enumerate(extra_lefts, 3):
                ev_lines.append(_fmt_ev(ex_c, clip_len))
                left_sum += f" ＋ 左{ex_i}: {ex_c['heading']}({ex_sc:.1f})"
        else:
            ev_lines.append(_fmt_ev(left_chunk, clip_len))
            left_sum = f"左: {left_chunk['heading']}({left_score:.1f})"

        if right_chunk:
            ev_lines.append(_fmt_ev(right_chunk, clip_len))
            summary = f"{left_sum} ⇔ 右: {right_chunk['heading']}({right_score:.1f}) [{right_reason}]"
        else:
            summary = f"{left_sum} ⇔ 右: 空 [{right_reason}]"

    if seen_ptr_hits:
        summary = f"[既読圧縮x{seen_ptr_hits}] " + summary

    lines = ["[手元の資料メモ]"] + ring0.sort_lines_chronologically(ev_lines)

    prefixes = []
    if rescued:
        prefixes.append("[抽象救済]")
    if via_synonym and syn_clusters:
        prefixes.append(f"[同義語:{syn_clusters[0]}]")
    if left2_chunk:
        l2_tag_name = "左2補完" if left2_complemented else "左2枠"
        prefixes.append(f"[{l2_tag_name}:{','.join(left2_new_terms[:2])}]")
    if prefixes:
        summary = " ".join(prefixes) + " " + summary

    return {
        "left": {
            "id": left_chunk["id"],
            "doc_title": left_chunk["doc_title"],
            "heading": left_chunk["heading"],
            "tags": left_chunk.get("tags", []),
            "score": left_score,
            "text": left_chunk["text"],
        },
        "left2": (
            {
                "id": left2_chunk["id"],
                "doc_title": left2_chunk["doc_title"],
                "heading": left2_chunk["heading"],
                "tags": left2_chunk.get("tags", []),
                "score": left2_score,
                "new_terms": left2_new_terms,
                "text": left2_chunk["text"],
            }
            if left2_chunk
            else None
        ),
        "extra_lefts": [
            {
                "id": ex_c["id"],
                "doc_title": ex_c["doc_title"],
                "heading": ex_c["heading"],
                "tags": ex_c.get("tags", []),
                "score": ex_sc,
                "text": ex_c["text"],
            }
            for ex_sc, ex_c in extra_lefts
        ],
        "right": (
            {
                "id": right_chunk["id"],
                "doc_title": right_chunk["doc_title"],
                "heading": right_chunk["heading"],
                "tags": right_chunk.get("tags", []),
                "score": right_score,
                "shared": shared_ents[:4],
                "text": right_chunk["text"],
            }
            if right_chunk
            else None
        ),
        "right_reason": right_reason,
        "prompt_block": "\n".join(lines),
        "summary": summary,
        "rescued": rescued,
        "fallback_promoted": fallback_promoted,
        "synonym_used": syn_clusters if (via_synonym or syn_clusters) else [],
        "english_source_mode": english_source_mode,
        "seen_ptr_hits": seen_ptr_hits,
    }


def run_post_reply_blink_saccade(st, reply_text, exclude_ids=None):
    """
    Ver.9.5 まばたきサッカード（Post-Reply Saccade・純粋CPU・0LLM・Write遮断）:
    返答中にためらい・未確認表現や資料言及があり、今回未参照のチャンクに決定打が眠っていれば
    次ターン末尾へ1行の『机のしおり』として静かに差し出す（TTL=1ターン・自動発言なし）。
    """
    if not ring0.should_run_blink_saccade(reply_text):
        return None
    store = load_doc_store()
    chunks = store.get("chunks", [])
    if not chunks:
        return None

    excluded = set(exclude_ids or ())
    r_sub = extract_substantive_words(reply_text)
    syn_terms, _ = expand_tech_synonyms(reply_text)
    syn_sub = extract_substantive_words(" ".join(syn_terms)) if syn_terms else set()
    if not r_sub and not syn_sub:
        return None

    base_scores = compute_bm25_scores(reply_text, chunks, include_title=False)
    syn_scores = (
        compute_bm25_scores(" ".join(syn_terms), chunks, include_title=False)
        if syn_terms
        else [0.0] * len(chunks)
    )

    best = None
    for idx, c in enumerate(chunks):
        cid = c.get("id")
        if cid in excluded:
            continue
        sc = base_scores[idx] + syn_scores[idx] * SYNONYM_WEIGHT
        if sc < LEFT_MIN_SCORE:
            continue
        own_h = c.get("has_own_heading")
        if own_h is None:
            own_h = bool(c.get("heading") and c.get("heading") != c.get("doc_title"))
        c_local = f"{c.get('heading', '')} {c.get('text', '')}" if own_h else c.get("text", "")
        c_sub = extract_substantive_words(c_local)
        if not has_substantive_overlap(r_sub, c_sub) and len(find_covered_query_terms(syn_sub, c_sub)) < 2:
            continue
        c_lines = [ln for ln in c.get("text", "").splitlines() if ln.strip()]
        if c_lines and (sum(1 for ln in c_lines if _looks_like_code_line(ln)) / len(c_lines)) >= 0.45:
            sc *= 0.72
        if sc >= LEFT_MIN_SCORE and (best is None or sc > best[0]):
            best = (round(sc, 3), c)

    if not best:
        return None
    sc, ch = best
    return {
        "id": ch.get("id", ""),
        "doc_title": ch.get("doc_title", ""),
        "heading": ch.get("heading", ""),
        "score": sc,
        "excerpt": re.sub(r"\s+", " ", str(ch.get("text", ""))).strip()[:120],
    }


def detect_drift_terms(reply_text, allowed_corpus, english_source_mode=False):
    """
    Phase 2.1 急所4対策：
    - 参照資料が英語主体（english_source_mode=True）の場合は、訳語カタカナを構造的に除外し、
      「①数値・単位」「②英字識別子・固有名」のみを脱線検知の対象とする。
    """
    n_reply = norm_nfkc(reply_text)
    n_allowed = norm_nfkc(allowed_corpus).lower()
    compact_allowed = re.sub(r"\s+", "", n_allowed)

    priority_groups = [[], [], []]

    for m in re.findall(r"\d+(?:\.\d+)?\s*(?:倍|%|ms|秒|GB|MB|kW|V|M|B|K|件|割|tokens|トークン|x)|\d+\.\d+", n_reply):
        priority_groups[0].append(m.strip())
    for m in re.findall(r"(?<![A-Za-z0-9_])[A-Za-z][A-Za-z0-9_\-]{1,}(?![A-Za-z0-9_])", n_reply):
        if m.lower() not in COMMON_ASCII_STOPWORDS:
            priority_groups[1].append(m)
    if not english_source_mode:
        for m in re.findall(r"[ァ-ヶー]{3,}", n_reply):
            if m not in COMMON_KATAKANA_STOPWORDS:
                priority_groups[2].append(m)

    drifts = []
    seen = set()
    for grp in priority_groups:
        for term in grp:
            k = term.lower()
            if k in seen:
                continue
            seen.add(k)
            compact_k = re.sub(r"\s+", "", k)
            if k not in n_allowed and compact_k not in compact_allowed:
                drifts.append(term)
                if len(drifts) >= 5:
                    return drifts
    return drifts


def update_dynamic_drift(st, reply_text, drift_terms, had_saccade, all_docs_lower=""):
    """
    Ver.10.3 物理軸②（資料外飛び出し・ドリフト強度）の2段固有名判定（0.0〜3.5）:
    - 数値・単位の飛び出し：+0.35（1ターン上限 +0.70）
    - 英字語（比較・仮説表現あり）：+0.00（健全な比較考察をスルー）
    - 英字語（断定文脈）：技術識別子 +0.15 / 資料外1語固有名 +0.10
    - 飛び出しなし：-0.15（ホーム 0.0 へ自然減衰）
    """
    pv = st.setdefault("pivots", dict(DEFAULT_PIVOTS))
    cur_d = float(pv.get("drift", DRIFT_HOME) or 0.0)
    if not had_saccade:
        new_d = clamp_drift(cur_d * 0.80)
        pv["drift"] = new_d
        return f"平常({new_d:.2f})"

    if not drift_terms:
        new_d = clamp_drift(max(DRIFT_HOME, cur_d - 0.15))
        pv["drift"] = new_d
        return f"誠実減衰({new_d:.2f})"

    n_reply = norm_nfkc(reply_text)
    delta = 0.0
    reasons = []
    num_hits = 0
    tech_id_hits = 0
    unseen_word_hits = 0
    hedged_entity_hits = 0

    for term in drift_terms:
        if NUM_TERM_RE.match(term):
            num_hits += 1
            delta += 0.35
            continue
        if re.match(r"^[A-Za-z][A-Za-z0-9_\-]+$", term):
            if term.lower() in COMMON_ASCII_STOPWORDS:
                continue
            pos = n_reply.lower().find(term.lower())
            window = n_reply[max(0, pos - 45) : min(len(n_reply), pos + len(term) + 45)] if pos != -1 else ""
            if COMPARE_HEDGE_RE.search(window):
                hedged_entity_hits += 1
                continue
            if is_technical_identifier(term):
                tech_id_hits += 1
                delta += 0.15
            elif term[0].isupper() and len(term) >= 4 and (not all_docs_lower or term.lower() not in all_docs_lower):
                unseen_word_hits += 1
                delta += 0.10

    delta = min(0.70, delta)
    if delta > 0:
        new_d = clamp_drift(cur_d + delta)
        if num_hits:
            reasons.append(f"数値飛出+{num_hits}")
        if tech_id_hits:
            reasons.append(f"技術識別子+{tech_id_hits}")
        if unseen_word_hits:
            reasons.append(f"資料外語+{unseen_word_hits}")
        if hedged_entity_hits:
            reasons.append(f"比較スルー{hedged_entity_hits}")
        pv["drift"] = new_d
        return f"上昇 {cur_d:.2f}→{new_d:.2f}（{' / '.join(reasons)}）"

    new_d = clamp_drift(cur_d * 0.90)
    pv["drift"] = new_d
    if hedged_entity_hits:
        return f"比較考察スルー({hedged_entity_hits}件) / {new_d:.2f}"
    return f"維持({new_d:.2f})"


def _get_doc_title_subject_words():
    """取り込み済み資料タイトルに含まれる共通主題語（ハイフン・アンダースコア区切り含む）を抽出する"""
    store = load_doc_store()
    subj = set()
    for d in store.get("docs", []):
        title = norm_nfkc(str(d.get("title", "")))
        for w in extract_substantive_words(title):
            subj.add(w.lower())
        for part in re.split(r"[\s_\-\.\/:：\(\)（）「」『』【】]+", title):
            pl = part.strip().lower()
            if len(pl) >= 3 and pl not in COMMON_ASCII_STOPWORDS and pl not in QUERY_GENERIC_WORDS:
                subj.add(pl)
    return subj


def find_related_question(st, user_text):
    """
    Phase 2.3 修正案B：
    - 資料タイトルに含まれる共通主題語（例: PHOTONAI）1語一致での誤消化を防ぐ
    - 「主題語以外の実質語が2語以上一致」OR「疑問固有の英字技術語（主題語以外）が1語以上一致」
      OR「明示的な疑問言及＋主題語以外の実質語1語以上一致」のみ関連疑問として提示する
    """
    qs = st.get("questions", [])
    if not qs:
        return None
    u_sub = extract_substantive_words(user_text)
    syn_terms, _ = expand_tech_synonyms(user_text)
    u_all = u_sub | extract_substantive_words(" ".join(syn_terms))
    if not u_all:
        return None

    title_subjects = _get_doc_title_subject_words()
    explicit_q_mention = bool(re.search(r"夢|疑問|解消|解決|持ち帰", user_text))
    best = None
    for idx, q_txt in enumerate(qs):
        _is_hl = ring0.is_half_lung_question(q_txt)
        _q_match_txt = ring0.strip_half_lung_boilerplate(q_txt) if _is_hl else q_txt
        q_sub = extract_substantive_words(_q_match_txt)
        if not q_sub:
            continue
        overlap = find_covered_query_terms(q_sub, u_all)
        if not overlap:
            continue
        non_subj_overlap = {w for w in overlap if w.lower() not in title_subjects}
        non_subj_en = [w for w in non_subj_overlap if re.search(r"[a-z]", w) and len(w) >= 4]
        _hl_specific = [w for w in non_subj_overlap if len(w) >= 2 and w not in ring0.HALF_LUNG_GENERIC_WORDS]
        score = len(non_subj_overlap) * 1.5 + len(non_subj_en) * 2.0 + len(overlap) * 0.2
        if (
            len(non_subj_en) >= 1
            or len(non_subj_overlap) >= 2
            or (explicit_q_mention and len(non_subj_overlap) >= 1)
            or (_is_hl and len(_hl_specific) >= 1)
        ):
            if best is None or score > best[0]:
                best = (score, idx, q_txt, sorted(non_subj_overlap or overlap)[:4])
    if not best:
        return None
    return {
        "q_num": best[1] + 1,
        "index": best[1],
        "text": best[2],
        "overlap": best[3],
    }


def strip_resolved_question_tags(reply_text):
    """AI出力から内部タグ [疑問解消: Q1] を抽出し、否定文脈を弾いた上で表示文から剥離する"""
    # TAG_NEGATION_GUARD_V1
    txt = reply_text or ""
    neg_before_re = re.compile(
        r"(?:解消できな|解決できな|解消しな|解決しな|判定不能|記載(?:は|が)な|見当たらな|付けな|つけな|付けず|つけず|付与しな|出さな|書かな|未解消|未解決|該当しな|保留|不明|根拠では[^\n。]{0,16}(?:な|できな))"
    )
    neg_after_re = re.compile(
        r"^\s*(?:は|を|も|など|等)?\s*(?:付けな|つけな|付けず|つけず|付与しな|出さな|書かな|使わな|入れな|不要|なし|無し|見送|保留|控え)"
    )
    found_nums = []
    for m in QUESTION_RESOLVED_TAG_RE.finditer(txt):
        before_raw = txt[max(0, m.start() - 48):m.start()]
        segs = [s.strip() for s in re.split(r"[。\n！？!?]", before_raw) if s.strip()]
        before_seg = segs[-1] if segs else ""
        after_seg = txt[m.end():min(len(txt), m.end() + 28)]
        if neg_before_re.search(before_seg) or neg_after_re.search(after_seg):
            continue
        num = int(m.group(1))
        if num not in found_nums:
            found_nums.append(num)
    cleaned = re.sub(r"[ \t]{2,}", " ", QUESTION_RESOLVED_TAG_RE.sub("", txt)).strip()
    return cleaned, found_nums


def build_cpu_resolved_memory_text(question_text, user_text, saccade):
    """
    Phase 2.3 修正案C（自己汚染ゼロ＋技術語優先抽出）：
    AIの自由記述を1文字も使わず、CPU側で決定論的に組み立てる。
    カッコ内の根拠語は一般英単語（incorrectly, inevitably 等）を除外し、
    1) ユーザー質問・疑問文と一致した固有名
    2) 技術識別子（CamelCase / アンダースコア / ハイフン / 全大文字略語 / 数値＋単位）
    だけを優先抽出する。見出し幅も40字へ拡大。
    """
    q_short = re.sub(r"\s+", " ", str(question_text or "")).strip()
    if len(q_short) > 44:
        q_short = q_short[:43] + "…"

    u_and_q_sub = extract_substantive_words(f"{user_text} {question_text}")
    headings = []
    priority_ents = []
    tech_ents = []
    seen_ent = set()

    for slot_key in ("left", "left2", "right"):
        ch = (saccade or {}).get(slot_key)
        if not ch:
            continue
        h = str(ch.get("heading", "")).strip()
        if h and h not in headings:
            headings.append(h[:40])
        for e in extract_entities(ch.get("text", "")[:520]):
            ek = e.lower()
            if ek in seen_ent or ek in COMMON_ASCII_STOPWORDS or len(e) < 2:
                continue
            # 1) 質問・疑問文と一致する語（最優先）
            if ek in u_and_q_sub or any(ek == uq for uq in u_and_q_sub):
                seen_ent.add(ek)
                priority_ents.append(e)
            # 2) 技術識別子・数値＋単位
            elif is_technical_identifier(e) or NUM_TERM_RE.match(e):
                seen_ent.add(ek)
                tech_ents.append(e)

    evidence_entities = (priority_ents + tech_ents)[:4]
    if headings:
        src_part = " / ".join(headings[:2])
        ent_part = f"（{', '.join(evidence_entities)}）" if evidence_entities else ""
        return f"【疑問解消】{q_short} ← 根拠:[{src_part}]{ent_part}"

    u_terms = sorted(extract_substantive_words(user_text))[:4]
    u_part = f"（{', '.join(u_terms)}）" if u_terms else ""
    return f"【疑問解消】{q_short} ← 対話確認{u_part}"


# ==============================================================================
# 2. 長期記憶・仮記憶ゲート（pending_memories）・ステート管理
# ==============================================================================

def get_identity_cfg(st=None):
    gen = (st or {}).get("genesis_memory") if isinstance(st, dict) else {}
    d = (st or {}).get("identity") if isinstance(st, dict) else {}
    if not isinstance(gen, dict): gen = {}
    if not isinstance(d, dict): d = {}
    nm = str(gen.get("ai_name") or d.get("ai_name") or "").strip()[:24]
    fp = str(gen.get("ai_first_person") or d.get("ai_first_person") or nm or "わたし").strip()[:12]
    uc = str(gen.get("user_call") or d.get("user_call") or "先輩").strip()[:20]
    return {"ai_first_person": fp, "ai_name": nm, "user_call": uc}


def _infer_ltm_meta(text, domain="", source="", verified="", scope=""):
    """Ver.10.4 記憶×知識一本化メタ推論（timeline_store へ委譲）"""
    return tstore.infer_unified_meta(text, domain=domain, source=source, verified=verified, scope=scope)


def find_unified_ltms(st, user_text, had_saccade=False, exclude_ids=None, limit=None):
    """Ver.10.4 統合タイムライン単一パス想起（記憶・知識・出典事実を一括BM25検索）"""
    all_entries = load_long_term_memory()
    return tstore.recall_unified_memories(
        all_entries,
        user_text,
        had_saccade=had_saccade,
        exclude_ids=exclude_ids,
        limit=limit,
    )


def find_relevant_ltms(st, user_text, had_saccade=False, exclude_ids=None, limit_mem=None, limit_rec=3):
    """後方互換ラッパ: 記憶・知識・検証済み資料事実を1本のリストへ統合返却（第2返り値は常に空）"""
    eff_lim = limit_mem if limit_mem is not None else None
    unified = find_unified_ltms(st, user_text, had_saccade=had_saccade, exclude_ids=exclude_ids, limit=eff_lim)
    return unified, []


def find_relevant_record_ltms(st, user_text, had_saccade=False, limit=4):
    """後方互換ラッパ（Ver.10.4 統合想起へ委譲）"""
    return find_unified_ltms(st, user_text, had_saccade=had_saccade, limit=limit)


def find_active_protected_conflict(st, user_text):
    """
    Ver.9.6.1 保護記憶（is_core / heavy / unknown）の食い違いを会話文脈から検知する（純CPU）:
      - 現在のユーザー発話と主題が一致する未解決衝突ペアを最大1件返す。
      - 直前ターンで未解決衝突を提示済みで、ユーザーが主語を省略して解答した場合も引き継ぐ。
    """
    _, conflicts = _load_ltm_with_conflicts_cached()
    if not conflicts:
        return None, False

    u_terms = ring0.extract_ltm_subject_terms(user_text)
    if u_terms:
        best = None
        for cf in conflicts:
            cf_terms = set(cf.get("shared_terms") or []) | ring0.extract_ltm_subject_terms(
                f"{cf.get('old_text', '')} {cf.get('new_text', '')}"
            )
            ov = {
                qt for qt in u_terms
                if qt in cf_terms or any((len(qt) >= 2 and len(ct) >= 2 and (qt in ct or ct in qt)) for ct in cf_terms)
            }
            strong_en = [w for w in ov if re.fullmatch(r"[a-z0-9_\-\.]+", w) and len(w) >= 3]
            if len(ov) >= 2 or len(strong_en) >= 1:
                sc = len(ov) * 2.0 + len(strong_en) * 1.5
                if best is None or sc > best[0]:
                    best = (sc, cf)
        if best is not None:
            return best[1], False

    prev_cf = (st or {}).get("last_active_conflict")
    if isinstance(prev_cf, dict) and prev_cf.get("old_id") and prev_cf.get("new_id"):
        for cf in conflicts:
            if cf.get("old_id") == prev_cf.get("old_id") and cf.get("new_id") == prev_cf.get("new_id"):
                if len(norm_nfkc(user_text).strip()) >= 2:
                    return cf, True
    return None, False


def resolve_memory_conflict(old_id, new_id, decision, user_note="", user_confirmed=True):
    """
    Ver.9.6.1 人間の確認と解答で保護記憶の食い違いを確定し、その解答を記憶へ刻む:
      - Ring 0 Write遮断遵守（user_confirmed=True 必須）
      - 履歴中はL1を改変せずKV維持のまま次ターンへ1行同期エッジを流す（Event Sourcing）
    """
    entries = load_long_term_memory()
    res = ring0.resolve_protected_conflict(
        entries,
        old_id=str(old_id or "").strip(),
        new_id=str(new_id or "").strip(),
        decision=str(decision or "").strip(),
        user_note=str(user_note or "").strip(),
        user_confirmed=bool(user_confirmed),
    )

    # 「その解答で記憶になる」: keep_both で具体的な区別メモがあれば確定記憶として刻む
    note_mem = str(res.get("note_memory_text") or "").strip()
    added_note_mem = False
    if res["decision"] == "keep_both" and len(note_mem) >= 8:
        existing_texts = {e.get("text") for e in entries}
        if note_mem not in existing_texts:
            now_iso = datetime.now().isoformat(timespec="seconds")
            src_rec = next((e for e in entries if e.get("id") == new_id), {})
            note_item = ring0.ensure_common_fields({
                "id": f"ltm_res_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}",
                "text": note_mem,
                "source_session": now_iso[:10],
                "created_at": now_iso,
                "recall_count": 1,
                "domain": src_rec.get("domain", "memory"),
                "source": "人間確認の解答",
                "verified": "resolved",
                "scope": src_rec.get("scope", "user"),
                "status": "promoted",
                "posture": "seated",
                "weight": "mid",
                "coexist_with": [str(old_id), str(new_id)],
            }, default_status="promoted", default_weight="mid", default_posture="seated")
            entries.append(note_item)
            added_note_mem = True
    elif res["decision"] == "supersede_old" and res.get("user_note"):
        new_r = next((e for e in entries if e.get("id") == new_id), None)
        if new_r is not None and res["user_note"] not in str(new_r.get("text", "")):
            new_r["condition"] = res["user_note"]

    save_long_term_memory(entries)
    STATE["last_active_conflict"] = None
    note_tail = f"（解答: {res['user_note']}）" if res.get("user_note") else ""
    if STATE.get("history"):
        STATE["pending_conflict_sync"] = f"[記憶の確定同期: {res['summary']}{note_tail}]"
    else:
        STATE["session_prefix_l0_l1"] = []
        STATE["pending_conflict_sync"] = ""
    save_state(STATE)
    return {
        "ok": True,
        "decision": res["decision"],
        "added_note_memory": added_note_mem,
        "message": f"{res['summary']}{note_tail}",
        "state": get_ui_state_payload(STATE),
    }
def _normalize_ltm_entries(raw_items):
    return tstore.normalize_unified_entries(raw_items)


def _cap_pending_memories(st, max_items=12):
    """仮記憶リストを不明・重み・コア保護付きでトリムする（単純スライスによる不明メモ喪失を防止）"""
    st["pending_memories"] = ring0.trim_records_preserving_protected(
        st.get("pending_memories", []),
        max_items=max_items,
        hard_cap=max(24, max_items * 2),
    )


def save_long_term_memory(entries):
    ring0.reconcile_superseded_memories(entries)
    trimmed = ring0.trim_records_preserving_protected(entries, max_items=300, hard_cap=600)
    payload = {
        "version": 1,
        "updated_at": datetime.now().isoformat(timespec="seconds"),
        "memories": trimmed,
    }
    _atomic_write_json(LTM_PATH, payload)
    with _CPU_CACHE_LOCK:
        _LTM_STORE_CACHE["key"] = None
        _LTM_STORE_CACHE["json"] = None
        _LTM_STORE_CACHE["conflicts_json"] = None
    tstore.clear_bm25_cache()


def _load_ltm_with_conflicts_cached(legacy_items=None):
    os.makedirs(MEMORY_DIR, exist_ok=True)
    if os.path.exists(LTM_PATH):
        ckey = None
        if not legacy_items:
            try:
                st_f = os.stat(LTM_PATH)
                ckey = (os.path.abspath(LTM_PATH), st_f.st_mtime_ns, st_f.st_size)
                with _CPU_CACHE_LOCK:
                    c_e_json = _LTM_STORE_CACHE["json"] if _LTM_STORE_CACHE["key"] == ckey else None
                    c_c_json = _LTM_STORE_CACHE["conflicts_json"] if _LTM_STORE_CACHE["key"] == ckey else None
                if c_e_json is not None and c_c_json is not None:
                    return json.loads(c_e_json), json.loads(c_c_json)
            except OSError:
                ckey = None
        with open(LTM_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        entries = _normalize_ltm_entries(data.get("memories", []))
        if legacy_items:
            existing = {e["text"] for e in entries}
            now_iso = datetime.now().isoformat(timespec="seconds")
            added = False
            for raw in legacy_items:
                txt = str(raw).strip()
                if len(txt) >= 4 and txt not in existing:
                    entries.append({
                        "id": f"ltm_mig_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}",
                        "text": txt,
                        "source_session": "migrated",
                        "created_at": now_iso,
                        "recall_count": 0,
                    })
                    existing.add(txt)
                    added = True
            if added:
                save_long_term_memory(entries)
        _, conflicts = ring0.reconcile_superseded_memories(entries, return_conflicts=True)
        if ckey is not None and not legacy_items:
            e_json = json.dumps(entries, ensure_ascii=False)
            c_json = json.dumps(conflicts, ensure_ascii=False)
            with _CPU_CACHE_LOCK:
                _LTM_STORE_CACHE["key"] = ckey
                _LTM_STORE_CACHE["json"] = e_json
                _LTM_STORE_CACHE["conflicts_json"] = c_json
        return entries, conflicts

    seed = legacy_items if legacy_items else DEFAULT_LTM_TEXTS
    entries = _normalize_ltm_entries(seed)
    save_long_term_memory(entries)
    _, conflicts = ring0.reconcile_superseded_memories(entries, return_conflicts=True)
    return entries, conflicts


def load_long_term_memory(legacy_items=None):
    entries, _ = _load_ltm_with_conflicts_cached(legacy_items=legacy_items)
    return entries


def append_long_term_memories(new_texts, source_session=None, meta_overrides=None):
    entries = load_long_term_memory()
    existing_texts = {e["text"] for e in entries}
    now_iso = datetime.now().isoformat(timespec="seconds")
    session_tag = source_session or now_iso[:10]
    added = []

    for raw in new_texts:
        cleaned = re.sub(r"^[\-\*・\d\.\s]+", "", str(raw)).strip()
        if len(cleaned) >= 6 and cleaned not in existing_texts:
            item = {
                "id": f"ltm_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}",
                "text": cleaned,
                "source_session": session_tag,
                "created_at": now_iso,
                "recall_count": 0,
            }
            _ov = meta_overrides if isinstance(meta_overrides, dict) else {}
            item["domain"], item["source"], item["verified"], item["scope"] = _infer_ltm_meta(
                cleaned,
                domain=_ov.get("domain", ""),
                source=_ov.get("source", ""),
                verified=_ov.get("verified", ""),
                scope=_ov.get("scope", ""),
            )
            if _ov.get("recall_hits"):
                item["recall_count"] = max(int(item.get("recall_count", 0) or 0), int(_ov.get("recall_hits", 0) or 0))
            if _ov.get("topic_key"):
                item["topic_key"] = _ov["topic_key"]
            if _ov.get("source_ref"):
                item["source_ref"] = _ov["source_ref"]
            if isinstance(_ov.get("compression_meta"), dict):
                item["compression_meta"] = dict(_ov["compression_meta"])
            if _ov.get("claim"):
                item["claim"] = _ov["claim"]
            if _ov.get("condition"):
                item["condition"] = _ov["condition"]
            for _rk in ("weight", "posture", "is_core"):
                if _rk in _ov and _ov[_rk] not in (None, ""):
                    item[_rk] = json.loads(json.dumps(_ov[_rk], ensure_ascii=False))
            ring0.ensure_common_fields(
                item,
                default_status="promoted",
                default_source_ref=item.get("source_ref") or item.get("source") or "manual_promoted",
                default_scope=item.get("scope", "base"),
                default_posture="seated",
            )
            if item.get("posture") == "seated" and item.get("weight") == "unknown":
                item["weight"] = "mid"
            entries.append(item)
            existing_texts.add(cleaned)
            added.append(item)

    if added:
        save_long_term_memory(entries)
    return entries, added


def get_long_term_memory_texts(limit=12):
    entries = load_long_term_memory()
    return [e["text"] for e in entries[-limit:]]


def _count_unplaced_pending(st):
    cnt = 0
    for p in (st.get("pending_memories") or []):
        if not isinstance(p, dict):
            continue
        if p.get("posture", "floating") == "floating" or p.get("weight", "unknown") == "unknown":
            cnt += 1
    return cnt


def build_session_l1_sections(st, max_seated=6, max_staging=4):
    """Ver.10.4 統合L1二段スナップショット選出（KV凍結プレフィックス用・timeline_store へ委譲）"""
    return tstore.select_l1_unified_sections(
        st, load_long_term_memory(), max_seated=max_seated, max_staging=max_staging
    )


def approve_pending_memory(pend_id=None, index=None, pend_ids=None, approve_all=False):
    pendings = list(STATE.get("pending_memories", []))
    targets = []
    target_indices = set()

    if approve_all:
        for i, item in enumerate(pendings):
            targets.append(item)
            target_indices.add(i)
    elif pend_ids is not None:
        id_set = {str(x) for x in (pend_ids or []) if str(x)}
        for i, item in enumerate(pendings):
            if str(item.get("id", "")) in id_set:
                targets.append(item)
                target_indices.add(i)
    elif pend_id is not None:
        for i, item in enumerate(pendings):
            if item.get("id") == pend_id:
                targets.append(item)
                target_indices.add(i)
                break
    elif index is not None:
        idx = int(index)
        if 0 <= idx < len(pendings):
            targets.append(pendings[idx])
            target_indices.add(idx)

    if not targets:
        raise ValueError("昇格対象の仮記憶が見つかりません")

    total_added = 0
    entries = load_long_term_memory()
    for target in targets:
        ring0.transition_status(target, "promoted", manual_approved=True, reason="human_manual_approve")
        entries, added = append_long_term_memories(
            [target["text"]],
            source_session=target.get("source_session"),
            meta_overrides=target,
        )
        total_added += len(added)

    STATE["pending_memories"] = [p for i, p in enumerate(pendings) if i not in target_indices]
    STATE["last_grey_count"] = _count_unplaced_pending(STATE)
    STATE["staging_sync_event"] = f"未開封の仮置き{len(targets)}件を正式記憶へ確定した"
    if STATE.get("history"):
        kv_note = "（※KV維持のため、このセッション内ではまだ反映されず次回の睡眠後に有効になります）"
    else:
        STATE["session_prefix_l0_l1"] = []
        kv_note = ""
    save_state(STATE)
    n_t = len(targets)
    return {
        "message": f"仮記憶 {n_t} 件を正式な長期記録へ確定しました（累計{len(entries)}件）{kv_note}",
        "approved_count": n_t,
        "added_count": total_added,
        "state": get_ui_state_payload(STATE),
    }


# STEP25_DREAM_QUARANTINE_AUDIT_V1
_COND_MARKER_RE = re.compile(
    r"(条件|前提|場合|限り|依存|次第|とき|際|範囲|未満|以上|以下|対象|除く|ただし|一方|比較|制約|未記載|記載はない|記述がない|裏付け|←\s*根拠|出典|環境下|において)"
)
_COND_NUM_RE = re.compile(
    r"\d+(?:\.\d+)?\s*(?:%|％|倍|件|回|ms|秒|分|時間|MB|GB|KB|MiB|W|kW|V|℃|°C|円|トークン|語|層|枠)"
)
_COND_OVERGEN_RE = re.compile(r"(常に|絶対|必ず|すべて|全て|完全に|万能|一切|確実に)")


def _resolve_raw_source_for_pending(item, state=None):
    """source_ref から CPU が生原文を物理直引きする（LLMに引用を書かせない・work参照対応）"""
    if not isinstance(item, dict):
        return ""
    if item.get("raw_source_text"):
        return str(item["raw_source_text"])
    sref = str(item.get("source_ref") or "").strip()
    if sref.startswith("doc_chunk:"):
        cid = sref.split(":", 1)[1]
        for store_fn in (load_doc_store, load_temp_doc_store):
            for c in store_fn().get("chunks", []):
                if c.get("id") == cid:
                    return str(c.get("text", ""))[:420]
    elif sref.startswith("session_ev:"):
        try:
            idx = int(sref.split(":", 1)[1])
            st_ref = state if isinstance(state, dict) else STATE
            evs = st_ref.get("session_evidence") or []
            if 0 <= idx < len(evs):
                return str(evs[idx])[:420]
        except Exception:
            pass
    return ""


def _inspect_pending_conditions(item, state=None):
    ring0.ensure_common_fields(item, default_status="quarantined")
    txt = str((item or {}).get("text", "")).strip()
    claim = str((item or {}).get("claim", "")).strip() or txt
    cond = str((item or {}).get("condition", "")).strip()
    if not cond and "（条件:" in txt:
        parts = txt.split("（条件:", 1)
        claim = parts[0].strip()
        cond = parts[1].rstrip("）").strip()
    item["claim"] = claim
    item["condition"] = cond

    is_spec = bool((item or {}).get("is_speculation")) or txt.startswith("[推測]") or bool(
        re.search(r"(かもしれない|と思われる|推測|仮説)", txt)
    )
    dom, src, ver, sc = _infer_ltm_meta(
        txt,
        domain=(item or {}).get("domain", ""),
        source=(item or {}).get("source", ""),
        verified=(item or {}).get("verified", ""),
        scope=(item or {}).get("scope", ""),
    )
    raw_src = _resolve_raw_source_for_pending(item, state=state)
    if raw_src and not item.get("raw_source_text"):
        item["raw_source_text"] = raw_src

    phys = ring0.inspect_two_slot_physical(
        claim,
        cond,
        raw_source_text=raw_src,
        is_speculation=is_spec,
        scope=sc,
    )
    cmeta = item.setdefault("compression_meta", {})
    cmeta["compressed"] = True
    cmeta["red_flags"] = phys["red_flags"]
    cmeta["dropped_tokens"] = phys["dropped_tokens"]
    cmeta["dropped_caveats"] = phys.get("dropped_caveats", [])
    cmeta["weasel_words"] = phys["weasel_words"]

    if sc == "user" or dom == "memory":
        if is_spec:
            return {"cond_status": "speculation", "cond_note": "推測フラグ（対話文脈）"}
        if (
            "FLAG_CAVEAT_DROP" in phys["red_flags"]
            or "FLAG_COND_DROP" in phys["red_flags"]
            or phys["weasel_words"]
        ):
            return {"cond_status": "needs_condition", "cond_note": phys["cond_note"]}
        return {"cond_status": "ok", "cond_note": "対話文脈（ユーザー領域・CPU物理検品OK）"}

    if phys["cond_status"] != "ok":
        return {"cond_status": phys["cond_status"], "cond_note": phys["cond_note"]}

    has_overgen = bool(_COND_OVERGEN_RE.search(claim))
    if has_overgen and not cond:
        cmeta["red_flags"] = list(dict.fromkeys(cmeta.get("red_flags", []) + ["FLAG_OVERGEN"]))
        return {"cond_status": "needs_condition", "cond_note": "断定過一般化（成立条件が未明記）"}

    return {"cond_status": "ok", "cond_note": phys["cond_note"]}


def _compress_temp_chunk_feynman(title, chunk_text):
    raw_t = re.sub(r"\s+", " ", str(chunk_text or "")).strip()
    if not raw_t:
        return ""
    sents = [s.strip() for s in re.split(r"(?<=[。！？\.])\s+", raw_t) if len(s.strip()) >= 14]
    if not sents:
        sents = [raw_t]

    def _score_sent(s):
        sc = 0
        if _COND_MARKER_RE.search(s):
            sc += 3
        if _COND_NUM_RE.search(s):
            sc += 2
        if re.search(r"(ため|により|によって|ので|結果|原理|仕組み|因果|because|therefore|when|under|causes?)", s, re.I):
            sc += 2
        if 24 <= len(s) <= 110:
            sc += 1
        return sc

    best = max(sents[:8], key=_score_sent)
    if len(best) > 96:
        best = best[:95] + "…"
    t_short = (str(title or "一時資料").strip()[:26] + "…") if len(str(title or "").strip()) > 26 else str(title or "一時資料").strip()
    return f"[一時知識検疫] {t_short}: {best}"


def _quarantine_temp_docs_to_pending(state, existing_all, today_str, now_iso, max_items=2):
    store = load_temp_doc_store()
    docs = store.get("docs") or []
    chunks = store.get("chunks") or []
    if not docs or not chunks:
        return []
    added = []
    for d in docs[:max_items]:
        did = d.get("doc_id")
        title = d.get("title") or "一時資料"
        d_chunks = [c for c in chunks if c.get("doc_id") == did]
        if not d_chunks:
            continue
        def _c_score(c):
            tags = set(c.get("tags") or [])
            txt = str(c.get("text", ""))
            sc = 0
            if "#limit" in tags or "#def" in tags:
                sc += 3
            if "#num" in tags or "#diff" in tags:
                sc += 2
            if "#table" in tags:
                sc -= 1
            if _COND_MARKER_RE.search(txt):
                sc += 2
            return sc
        best_c = max(d_chunks, key=_c_score)
        line = _compress_temp_chunk_feynman(title, best_c.get("text", ""))
        if not line or line in existing_all:
            continue
        existing_all.add(line)
        raw_chunk_txt = str(best_c.get("text", "")).strip()[:420]
        cond_tokens = ring0.extract_numeric_and_limit_tokens(raw_chunk_txt)[:4]
        cond_line = f"出典:{str(title)[:24]} / 条件語:{', '.join(cond_tokens)}" if cond_tokens else f"出典:{str(title)[:28]}（一時資料1晩TTL検疫）"
        item = ring0.ensure_common_fields({
            "id": f"pend_tq_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}_{len(added)}",
            "text": f"{line}（条件: {cond_line}）",
            "claim": line,
            "condition": cond_line,
            "raw_source_text": raw_chunk_txt,
            "is_speculation": False,
            "source_session": today_str,
            "created_at": now_iso,
            "domain": "record",
            "source": str(title)[:36],
            "verified": "verified",
            "scope": "base",
            "status": "quarantined",
            "source_ref": f"doc_chunk:{best_c.get('id', did)}",
            "recall_hits": 0,
            "quarantine_tag": "temp_2slot_diff",
        }, default_status="quarantined", default_source_ref=f"doc_chunk:{best_c.get('id', did)}", default_scope="base")
        item.update(_inspect_pending_conditions(item, state=state))
        state.setdefault("pending_memories", []).append(item)
        added.append(item)
    if added:
        _cap_pending_memories(state, max_items=12)
    return added


def edit_pending_memory(pend_id=None, index=None, text=None, claim=None, condition=None, scope=None, domain=None):
    pendings = list(STATE.get("pending_memories", []))
    target = None
    if pend_id is not None:
        for item in pendings:
            if item.get("id") == pend_id:
                target = item
                break
    elif index is not None:
        idx = int(index)
        if 0 <= idx < len(pendings):
            target = pendings[idx]
    if target is None:
        raise ValueError("編集対象の仮記憶が見つかりません")

    if claim is not None or condition is not None:
        new_cl = str(claim if claim is not None else target.get("claim", target.get("text", ""))).strip()
        new_cd = str(condition if condition is not None else target.get("condition", "")).strip()
        if len(new_cl) < 4:
            raise ValueError("結論(claim)が短すぎます（4文字以上）")
        target["claim"] = new_cl
        target["condition"] = new_cd
        new_txt = f"{new_cl}（条件: {new_cd}）" if new_cd else new_cl
    else:
        new_txt = str(text if text is not None else target.get("text", "")).strip()
        if len(new_txt) < 4:
            raise ValueError("仮記憶テキストが短すぎます（4文字以上）")
        target["claim"] = new_txt
        target["condition"] = str(target.get("condition", "")).strip()
    target["text"] = new_txt
    target["topic_key"] = ring0.normalize_topic_key(new_txt)
    target["is_speculation"] = new_txt.startswith("[推測]")

    req_dom = domain if domain in ("record", "memory", "knowledge") else target.get("domain", "")
    req_sc = scope if scope in ("base", "user") else target.get("scope", "")
    dom, src, ver, sc = _infer_ltm_meta(
        new_txt,
        domain=req_dom,
        source=target.get("source", ""),
        verified=target.get("verified", ""),
        scope=req_sc,
    )
    target["domain"] = dom
    target["source"] = src
    target["verified"] = ver
    target["scope"] = sc
    target.update(_inspect_pending_conditions(target))
    target["edited_at"] = datetime.now().isoformat(timespec="seconds")

    STATE["pending_memories"] = pendings
    STATE["staging_sync_event"] = "未開封の仮置きの条件を更新した"
    save_state(STATE)
    return {
        "ok": True,
        "message": f"仮記憶を更新しました（{target['cond_note']}）",
        "item": target,
        "state": get_ui_state_payload(STATE),
    }


def reject_pending_memory(pend_id=None, index=None, clear_all=False, pend_ids=None):
    pendings = list(STATE.get("pending_memories", []))
    removed_indexed = []
    remaining = []

    if clear_all:
        removed_indexed = [(i, p) for i, p in enumerate(pendings)]
        remaining = []
    elif pend_ids is not None:
        id_set = {str(x) for x in (pend_ids or []) if str(x)}
        for i, p in enumerate(pendings):
            if str(p.get("id", "")) in id_set:
                removed_indexed.append((i, p))
            else:
                remaining.append(p)
    elif pend_id is not None:
        for i, p in enumerate(pendings):
            if p.get("id") == pend_id:
                removed_indexed.append((i, p))
            else:
                remaining.append(p)
    elif index is not None:
        idx = int(index)
        if 0 <= idx < len(pendings):
            for i, p in enumerate(pendings):
                if i == idx:
                    removed_indexed.append((i, p))
                else:
                    remaining.append(p)

    removed_items = [p for _, p in removed_indexed]
    if not removed_items and not clear_all:
        raise ValueError("破棄対象の仮記憶が見つかりません")

    if removed_items:
        STATE["last_rejected_pending"] = {
            "at": datetime.now().isoformat(timespec="seconds"),
            "items": json.loads(json.dumps(removed_items, ensure_ascii=False)),
            "indices": [i for i, _ in removed_indexed],
        }

    STATE["pending_memories"] = remaining
    STATE["last_grey_count"] = _count_unplaced_pending(STATE)
    STATE["staging_sync_event"] = (
        f"未開封の仮置き{len(removed_items)}件をすべて流した"
        if clear_all
        else f"未開封の仮置き{len(removed_items)}件を流した"
    )
    save_state(STATE)
    cnt = len(removed_items)
    msg = (
        f"未開封の仮置き {cnt} 件をすべて流しました（長期記録は未変更・元に戻せます）"
        if clear_all
        else f"未開封の仮置き {cnt} 件を流しました（長期記録は未変更・元に戻せます）"
    )
    return {
        "message": msg,
        "rejected_count": cnt,
        "can_undo": bool(removed_items),
        "state": get_ui_state_payload(STATE),
    }


def undo_last_rejected_pending():
    """Ver.9.4 直前に流した未開封の仮置きを元の順番ごとワンクリック復元する"""
    snap = STATE.get("last_rejected_pending")
    items = (snap.get("items") if isinstance(snap, dict) else None) or []
    indices = (snap.get("indices") if isinstance(snap, dict) else None) or []
    if not items:
        raise ValueError("元に戻せる未開封の仮置きがありません")

    cur = list(STATE.get("pending_memories", []))
    existing_ids = {p.get("id") for p in cur if isinstance(p, dict) and p.get("id")}
    existing_texts = {p.get("text") for p in cur if isinstance(p, dict)}
    restored = 0
    for pos_i, item in enumerate(items):
        if not isinstance(item, dict):
            continue
        if (item.get("id") and item.get("id") in existing_ids) or (item.get("text") in existing_texts):
            continue
        ring0.ensure_common_fields(item, default_status="quarantined")
        orig_idx = int(indices[pos_i]) if pos_i < len(indices) else len(cur)
        ins_at = max(0, min(len(cur), orig_idx))
        cur.insert(ins_at, item)
        if item.get("id"):
            existing_ids.add(item["id"])
        existing_texts.add(item.get("text"))
        restored += 1

    STATE["pending_memories"] = cur
    _cap_pending_memories(STATE, max_items=12)
    STATE["last_rejected_pending"] = None
    STATE["last_grey_count"] = _count_unplaced_pending(STATE)
    STATE["staging_sync_event"] = f"流した未開封の仮置き{restored}件を机の端へ戻した"
    save_state(STATE)
    return {
        "message": f"流した未開封の仮置き {restored} 件を机の端へ戻しました",
        "restored_count": restored,
        "state": get_ui_state_payload(STATE),
    }


def ensure_state_schema(st):
    changed = False
    legacy_ltm = st.pop("long_term_memory", None)
    if legacy_ltm is not None:
        changed = True
    load_long_term_memory(legacy_ltm)

    # Ver.10.3: 感情AI側の化石フィールドおよび旧バージョン未使用フィールドを安全に自動掃除
    for obsolete_k in (
        "seesaw", "prev_ans", "eternal_mysteries", "session_raw_qualia",
        "unconscious_imprints", "sediment_candidates", "core_prefix", "fixed_traits",
        "staging_knowledge", "yasakani_anchor", "yasakani_anchor_stale", "yasakani_last_rebake_turn",
        "skew_streak", "cpu_b1", "lens_filtered_ltm", "lens_filtered_imprints",
        "ans_mode", "locked_ans", "nerve_mode", "nerve_7", "emotions_19", "load_control",
    ):
        if obsolete_k in st:
            st.pop(obsolete_k, None)
            changed = True

    for key, default_val in [
        ("ans", dict(DEFAULT_STATE["ans"])),
        ("questions", []),
        ("history", []),
        ("pinned_anchors", []),
        ("pending_memories", []),
        ("session_evidence", []),
        ("session_prefix_l0_l1", []),
        ("seen_chunk_turns", {}),
        ("unresolved_thorns", []),
        ("resolved_questions", []),
        ("question_attempts", {}),
        ("question_flags", {}),
        ("min_b1_state", {"topic_strikes": {}, "volatile_pin": "", "volatile_pin_ttl": 0, "last_topic_key": ""}),
        ("turn_counter", 0),
        ("last_saccade", dict(DEFAULT_STATE["last_saccade"])),
    ]:
        if key not in st:
            st[key] = default_val
            changed = True

    for sk, sv in DEFAULT_STATE["last_saccade"].items():
        if sk not in st["last_saccade"]:
            st["last_saccade"][sk] = sv
            changed = True

    # ans は物理疲労(fatigue)のみ保持し、擬似自律神経(symp/para/oxt)を掃除
    if not isinstance(st.get("ans"), dict):
        st["ans"] = {"fatigue": 0.05}
        changed = True
    else:
        for _ob_a in ("sympathetic", "parasympathetic", "oxt"):
            if _ob_a in st["ans"]:
                st["ans"].pop(_ob_a, None)
                changed = True
        if "fatigue" not in st["ans"]:
            st["ans"]["fatigue"] = 0.05
            changed = True

    if "pivots" not in st or not isinstance(st["pivots"], dict):
        st["pivots"] = dict(DEFAULT_PIVOTS)
        changed = True
    else:
        if "drift" not in st["pivots"]:
            old_g = st["pivots"].pop("guilt", None)
            st["pivots"]["drift"] = clamp_drift(max(0.0, float(old_g) - 2.0)) if old_g is not None else DRIFT_HOME
            changed = True
        for _ob_p in ("safety_floor", "guilt", "guilt_locked"):
            if _ob_p in st["pivots"]:
                st["pivots"].pop(_ob_p, None)
                changed = True
        if st["pivots"].get("phase") != DEFAULT_PIVOTS["phase"]:
            st["pivots"]["phase"] = DEFAULT_PIVOTS["phase"]
            changed = True

    ring0.ensure_governor_state(st)
    ring0.ensure_speech_and_self_name_state(st)
    ring0.ensure_affection_state(st)
    ring0.ensure_genesis_state(st)
    st.setdefault("mitsume_ear_enabled", False)
    st.setdefault("daytime_append_only", True)
    st.setdefault("ephemeral_sticky_notes", False)
    st.setdefault("pending_bookmark", None)
    for _pm in st.get("pending_memories", []):
        if isinstance(_pm, dict):
            ring0.ensure_common_fields(_pm, default_status="quarantined")

    if isinstance(st.get("identity"), dict) and "preset" in st["identity"]:
        st["identity"].pop("preset", None)
        changed = True
    if isinstance(st.get("last_gear"), dict) and "deep_1pass" in st["last_gear"]:
        st["last_gear"].pop("deep_1pass", None)
        changed = True
    if "last_meta" not in st:
        st["last_meta"] = dict(DEFAULT_STATE["last_meta"])
        changed = True
    else:
        for _ob_m in ("feel_label", "delta_summary", "guilt_note", "ring_resonance"):
            if _ob_m in st["last_meta"]:
                st["last_meta"].pop(_ob_m, None)
                changed = True
        for k, v in DEFAULT_STATE["last_meta"].items():
            st["last_meta"].setdefault(k, v)
    return st, changed


def load_state():
    if os.path.exists(STATE_PATH):
        with open(STATE_PATH, "r", encoding="utf-8") as f:
            st = json.load(f)
    else:
        st = json.loads(json.dumps(DEFAULT_STATE, ensure_ascii=False))
    st, changed = ensure_state_schema(st)
    if changed or not os.path.exists(STATE_PATH):
        save_state(st)
    return st


def save_state(st):
    global _STATE_REV
    _atomic_write_json(STATE_PATH, st)
    if st is globals().get("STATE"):
        _STATE_REV += 1


def toggle_pinned_anchor(text):
    clean = str(text or "").strip()
    if not clean:
        raise ValueError("固定するテキストが空です")
    anchors = list(STATE.get("pinned_anchors", []))
    if clean in anchors:
        anchors = [a for a in anchors if a != clean]
        msg = "生アンカーの固定を解除しました"
    else:
        anchors.append(clean[:260])
        anchors = anchors[-5:]
        msg = "生アンカー（共有前提）に固定しました"
    STATE["pinned_anchors"] = anchors
    save_state(STATE)
    return {"message": msg, "state": get_ui_state_payload(STATE)}


def delete_long_term_memory(index=None, text=None, clear_all=False, mem_id=None, user_confirmed=True):
    entries = load_long_term_memory()
    blocked_notes = []
    if clear_all:
        if user_confirmed:
            new_entries = []
        else:
            new_entries = []
            for e in entries:
                can_del, rsn = ring0.can_delete_memory_record(e, user_confirmed=False)
                if not can_del:
                    new_entries.append(e)
                    blocked_notes.append(f"{e.get('id')}({rsn})")
    elif mem_id is not None and str(mem_id).strip():
        target_id = str(mem_id).strip()
        removed_one = False
        new_entries = []
        for e in entries:
            if not removed_one and e.get("id") == target_id:
                can_del, rsn = ring0.can_delete_memory_record(e, user_confirmed=user_confirmed)
                if not can_del:
                    raise PermissionError(f"削除保護ロック中（{rsn}: 不明≠軽・コア記憶は人間確認なしでは削除できません）")
                removed_one = True
                continue
            new_entries.append(e)
        if not removed_one and text is not None:
            target = str(text)
            new_entries = []
            for e in entries:
                if not removed_one and e.get("text") == target:
                    can_del, rsn = ring0.can_delete_memory_record(e, user_confirmed=user_confirmed)
                    if not can_del:
                        raise PermissionError(f"削除保護ロック中（{rsn}）")
                    removed_one = True
                    continue
                new_entries.append(e)
        if not removed_one:
            raise KeyError("指定されたIDの長期記録が見つかりません")
    elif text is not None:
        target = str(text)
        removed_one = False
        new_entries = []
        for e in entries:
            if not removed_one and e.get("text") == target:
                can_del, rsn = ring0.can_delete_memory_record(e, user_confirmed=user_confirmed)
                if not can_del:
                    raise PermissionError(f"削除保護ロック中（{rsn}）")
                removed_one = True
                continue
            new_entries.append(e)
    elif index is not None:
        idx = int(index)
        if idx < 0 or idx >= len(entries):
            raise IndexError("指定された長期記録の番号が範囲外です")
        can_del, rsn = ring0.can_delete_memory_record(entries[idx], user_confirmed=user_confirmed)
        if not can_del:
            raise PermissionError(f"削除保護ロック中（{rsn}）")
        new_entries = [e for i, e in enumerate(entries) if i != idx]
    else:
        raise ValueError("削除対象が指定されていません")

    save_long_term_memory(new_entries)
    if STATE.get("history"):
        msg = "長期記録を更新しました（※KV維持のため、このセッション内ではまだ反映されず次回の睡眠後に有効になります）"
    else:
        STATE["session_prefix_l0_l1"] = []
        msg = "長期記録を更新しました"
    save_state(STATE)
    return {"message": msg, "state": get_ui_state_payload(STATE)}


def delete_question_item(index=None, text=None, clear_all=False):
    qs = list(STATE.get("questions", []))
    if clear_all:
        new_qs = []
    elif index is not None:
        idx = int(index)
        if idx < 0 or idx >= len(qs):
            raise IndexError("指定された疑問の番号が範囲外です")
        new_qs = [q for i, q in enumerate(qs) if i != idx]
    elif text is not None:
        target = str(text)
        removed_one = False
        new_qs = []
        for q in qs:
            if not removed_one and q == target:
                removed_one = True
                continue
            new_qs.append(q)
    else:
        raise ValueError("削除対象が指定されていません")

    STATE["questions"] = new_qs
    active_q_set = set(new_qs)
    STATE["question_attempts"] = {k: v for k, v in STATE.get("question_attempts", {}).items() if k in active_q_set}
    STATE["question_flags"] = {k: v for k, v in STATE.get("question_flags", {}).items() if k in active_q_set}
    msg = "疑問リストを更新しました"
    save_state(STATE)
    return {"message": msg, "state": get_ui_state_payload(STATE)}


def get_ui_state_payload(st):
    payload = dict(st)
    _all_ltms_ui, _prot_conflicts_ui = _load_ltm_with_conflicts_cached()
    _ltm_tail = _all_ltms_ui[-20:]
    payload["long_term_memory"] = [e["text"] for e in _ltm_tail]
    payload["protected_conflicts"] = _prot_conflicts_ui
    payload["clarity_lightness"] = ring0.compute_morning_clarity_and_lightness(st, _all_ltms_ui)
    payload["long_term_memory_items"] = [
        {
            "id": e.get("id", ""),
            "text": e.get("text", ""),
            "display_text": ring0.format_l1_parallax_line(e).lstrip("・"),
            "status": e.get("status", "promoted"),
            "superseded_by": e.get("superseded_by", ""),
            "weight": e.get("weight", "mid"),
            "posture": e.get("posture", "seated"),
            "is_core": bool(e.get("is_core", False)),
            "recall_hits": int(e.get("recall_hits", e.get("recall_count", 0)) or 0),
        }
        for e in _ltm_tail
    ]
    payload["pending_memories"] = list(st.get("pending_memories", []))
    _lrp = st.get("last_rejected_pending")
    payload["undo_pending_count"] = len((_lrp.get("items") if isinstance(_lrp, dict) else None) or [])
    payload["governor"] = dict(ring0.ensure_governor_state(st))
    _, _sn_ui = ring0.ensure_speech_and_self_name_state(st)
    payload["self_name_state"] = dict(_sn_ui)
    payload["affection_axis"] = dict(ring0.ensure_affection_state(st))
    payload["affection_triad"] = ring0.compute_affection_triad(st)
    payload["affection_modes"] = dict(ring0.AFFECTION_MODES)
    payload["floor_modes"] = dict(ring0.FLOOR_PROFILES)
    payload["genesis_memory"] = dict(ring0.ensure_genesis_state(st))
    payload["zero_system_prompt"] = bool(st.get("zero_system_prompt", True))
    payload["genesis_l0_messages"] = ring0.build_genesis_l0_messages(st)
    payload["mitsume_ear_enabled"] = bool(st.get("mitsume_ear_enabled", True))
    payload["daytime_append_only"] = bool(st.get("daytime_append_only", True))
    payload["ephemeral_sticky_notes"] = bool(st.get("ephemeral_sticky_notes", False))
    payload["parallel_slots"] = ENGINE_PARALLEL_SLOTS
    payload["sanctuary_active"] = SANCTUARY_ACTIVE
    payload["max_ctx"] = ENGINE_MAX_CTX
    payload["mitsume_available"] = bool(MITSUME_EAR.available)
    payload["mitsume_status"] = str(MITSUME_EAR.status_note)
    payload["mitsume_vocab_size"] = len(MITSUME_EAR.vocab_chars)
    payload["ltm_file"] = LTM_PATH
    store = load_doc_store()
    payload["docs"] = store.get("docs", [])
    payload["doc_chunk_total"] = len(store.get("chunks", []))
    t_store = load_temp_doc_store()
    payload["temp_docs"] = t_store.get("docs", [])
    payload["temp_chunk_total"] = len(t_store.get("chunks", []))
    payload["inbox_dir"] = INBOX_DIR
    payload["pdf_backend"] = detect_pdf_backend() or "未導入"
    payload["engine_backend"] = ENGINE_BACKEND
    payload["engine_url"] = LLAMA_URL
    return payload


igate.bind_runtime(sys.modules[__name__])
STATE = load_state()
MITSUME_EAR = ring0.MitsumeEar()
MITSUME_EAR.ensure_loaded()


# ==============================================================================
# 3. サンプリング制御・2層視界構築・一方通行バルブ（Ver.10.3 物理3軸純化版）
# ==============================================================================

def _resolve_optional_max_tokens():
    raw = os.environ.get("ENGINE_MAX_TOKENS", "").strip()
    if raw.isdigit() and int(raw) > 0:
        return int(raw)
    return None


def calc_sampling(ans, st=None, mode="normal"):
    opt_max_tok = _resolve_optional_max_tokens()
    if mode == "sleep":
        return {"temperature": 0.35, "top_p": 0.85, "max_tokens": opt_max_tok}
    if mode == "dream":
        return {"temperature": 0.88, "top_p": 0.94, "max_tokens": opt_max_tok}
    if mode == "verify":
        return {"temperature": 0.20, "top_p": 0.85, "max_tokens": opt_max_tok}

    drift_damp = 0.0
    fat_damp = 0.0
    b1_tb, b1_pb = 0.0, 0.0
    base_temp, base_top_p = (0.56, 0.86)
    if isinstance(st, dict):
        base_temp, base_top_p, _ = ring0.compute_style_sampling_target(st)
        d_val = float((st.get("pivots") or {}).get("drift", DRIFT_HOME) or 0.0)
        if d_val > 0.0:
            drift_damp = min(0.08, d_val * 0.03)
        gov = st.get("governor") or {}
        fat_damp = float(gov.get("fatigue_damp", 0.0) or 0.0)
        _b1 = st.get("min_b1_state") or {}
        b1_tb = float(_b1.get("active_temp_bias", 0.0) or 0.0)
        b1_pb = float(_b1.get("active_top_p_bias", 0.0) or 0.0)
    t_lo = 0.35 if (b1_tb < -1e-6 or fat_damp > 0.05) else 0.42
    temp = round(max(t_lo, min(0.84, base_temp - drift_damp - fat_damp + b1_tb)), 2)
    top_p = round(max(0.72, min(0.95, base_top_p + b1_pb)), 2)
    return {"temperature": temp, "top_p": top_p, "max_tokens": opt_max_tok}


def build_intero_layered(
    st,
    saccade_block="",
    related_q=None,
    record_ltms=None,
    gear_num=2,
    mood_stamp_block="",
    grey_edge_block="",
    bookmark_block="",
    recalled_ltms=None,
    conflict_block="",
    conflict_sync_block="",
    unified_timeline_block="",
    gap_mirror_block="",
):
    """
    Ver.10.3 永続イベントエッジ vs 消える付箋レーンの2層分離＋単一年表＋視界の空白ミラー:
      - persistent_blocks: [仮置き同期:] / [記憶の確定同期:] / [自分:]（状態遷移ログ＝履歴に残す）
      - ephemeral_blocks : [共有メモ] / [記憶・資料メモ(単一年表)] / [机のしおり:] / [視界の空白:]（その場限りの視界）
    """
    persistent_blocks = []
    if grey_edge_block:
        persistent_blocks.append(grey_edge_block)
    if conflict_sync_block:
        persistent_blocks.append(conflict_sync_block)
    if mood_stamp_block:
        persistent_blocks.append(mood_stamp_block)

    ephemeral_blocks = []
    anchors = st.get("pinned_anchors", [])
    if anchors and gear_num != 1:
        anc_lines = "\n".join(f"・{a}" for a in anchors[-5:])
        ephemeral_blocks.append(f"[共有メモ]\n{anc_lines}")
    if unified_timeline_block:
        ephemeral_blocks.append(unified_timeline_block)
    else:
        if recalled_ltms:
            ephemeral_blocks.append("[記憶・知識メモ]\n" + "\n".join(recalled_ltms))
        if saccade_block:
            ephemeral_blocks.append(saccade_block)
    if conflict_block:
        ephemeral_blocks.append(conflict_block)
    if record_ltms:
        ephemeral_blocks.append("[関連する過去の資料メモ]\n" + "\n".join(record_ltms))
    if bookmark_block:
        ephemeral_blocks.append(bookmark_block)
    if related_q and gear_num != 1:
        ephemeral_blocks.append(f"[関連する持ち帰り疑問 Q{related_q['q_num']}: {related_q['text']}]")
    # Ver.10.7b: gap_mirror_block は末尾近接効果のため発話直後([今の質感:]の直前)へ隣接配置する
    _ = gap_mirror_block

    p_str = ("\n\n" + "\n\n".join(persistent_blocks)) if persistent_blocks else ""
    e_str = ("\n\n" + "\n\n".join(ephemeral_blocks)) if ephemeral_blocks else ""
    return "", p_str, e_str


def build_ephemeral_valve(st, gear_num=2, has_gap_mirror=False):
    """Ring 0 -> Ring 3 精神的オノマトペ質感バルブ（SYS:0完全統一・平常時0文字・発火時最大2レバー）"""
    ic = get_identity_cfg(st)
    cur_turn = int(st.get("turn_counter", 0) or 0)
    sn_cue, sn_cliff = ring0.consume_self_name_cue(
        st,
        turn_no=cur_turn,
        ai_name=ic.get("ai_name", ""),
        user_call=ic.get("user_call", ""),
    )
    _gov = st.get("governor") or {}
    _raw_entries = _gov.get("last_valve_entries") or []
    base_lines = ring0.filter_emergency_valve_lines(_raw_entries)
    valve_lines = []
    if has_gap_mirror:
        # Ver.10.8 調停ルール: 青(安全・停止) > 赤(推進・調律) — 空白シャッター時は単独停止
        valve_lines = ["ぴしっと青く口が閉じる"]
        vpin = ""
    else:
        if sn_cue and sn_cue not in valve_lines:
            valve_lines.append(sn_cue)
        for ln in base_lines:
            if ln and ln not in valve_lines:
                valve_lines.append(ln)
        _has_b1_entry = any(isinstance(x, (tuple, list)) and len(x) >= 1 and str(x[0]) == "B1" for x in _raw_entries)
        vpin = "" if _has_b1_entry else (st.get("min_b1_state") or {}).get("volatile_pin", "")
    text = ring0.build_ring3_valve_block(valve_lines, gear_num=gear_num, volatile_pin=vpin)
    if not text:
        return "", "none", "", sn_cliff
    compact_list = []
    for x in valve_lines[:2]:
        sx = str(x).strip()
        if sx and sx not in compact_list:
            compact_list.append(sx)
    if vpin and gear_num != 1 and len(compact_list) < 2 and vpin not in compact_list:
        compact_list.append(vpin)
    requested_compact = " / ".join(compact_list)
    return text, "texture_cue", requested_compact, sn_cliff


# ==============================================================================
# 4. LLM呼び出し（排他制御付き）＆ハンドラ
# ==============================================================================

def post_json(url, payload, timeout=300):
    hdrs = {"Content-Type": "application/json"}
    if ENGINE_API_KEY:
        hdrs["Authorization"] = f"Bearer {ENGINE_API_KEY}"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=hdrs,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        raw = r.read().decode("utf-8", errors="replace")
        return json.loads(raw) if raw.strip() else {}


def _extract_clean_prompt_len(msgs):
    """出力予算の比例算出用に、最終ユーザー発話からシステム注記タグを除いた実質文字数を返す"""
    if not msgs:
        return 0
    raw = msgs[-1].get("content", "")
    if isinstance(raw, list):
        parts = [str(p.get("text", "")) for p in raw if isinstance(p, dict) and p.get("type") == "text"]
        raw = "\n".join(parts)
    lines = [ln.strip() for ln in str(raw or "").splitlines() if ln.strip() and not ln.strip().startswith(("[", "<", "・"))]
    return len("".join(lines)) if lines else len(str(raw or ""))


def _resolve_output_budget(msgs, mode="normal", gear_num=None, solo=False, raw_max_tok=None):
    """ギアと入力量に比例した出力予算を返す（ENGINE_MAX_TOKENS=0 で無制限復帰可）"""
    if raw_max_tok is not None and int(raw_max_tok) > 0:
        return int(raw_max_tok)
    env_mt = os.environ.get("ENGINE_MAX_TOKENS", "").strip()
    if env_mt:
        try:
            v = int(env_mt)
            return None if v <= 0 else v
        except ValueError:
            pass
    if mode == "verify":
        return 180
    if mode != "normal":
        return 768
    if gear_num == 1:
        return 256
    ulen = _extract_clean_prompt_len(msgs)
    if solo or ulen >= 400:
        return 1024
    if ulen >= 120:
        return 640
    return 384


def post_chat_stream(url, payload, mode="normal", use_breaker=True, timeout=300):
    """
    SSEストリーミング受信しつつ、Ring 0 構造ブレーカーが発火した瞬間にHTTP接続を切断する。
    非ストリーム応答や stream_options 非対応バックエンドには自動でフォールバックする。
    """
    hdrs = {"Content-Type": "application/json", "Accept": "text/event-stream"}
    if ENGINE_API_KEY:
        hdrs["Authorization"] = f"Bearer {ENGINE_API_KEY}"

    def _open_stream(pl_obj):
        req = urllib.request.Request(
            url,
            data=json.dumps(pl_obj, ensure_ascii=False).encode("utf-8"),
            headers=hdrs,
            method="POST",
        )
        return urllib.request.urlopen(req, timeout=timeout)

    pl_stream = dict(payload)
    pl_stream["stream"] = True
    if ENGINE_BACKEND in ("lmstudio", "llama_cpp", "openai", "ollama"):
        pl_stream["stream_options"] = {"include_usage": True}

    try:
        resp = _open_stream(pl_stream)
    except urllib.error.HTTPError as e:
        if e.code in (400, 422) and "stream_options" in pl_stream:
            pl_retry = dict(pl_stream)
            pl_retry.pop("stream_options", None)
            try:
                resp = _open_stream(pl_retry)
            except urllib.error.HTTPError:
                pl_plain = dict(payload)
                pl_plain["stream"] = False
                res = post_json(url, pl_plain, timeout=timeout)
                m = (res.get("choices") or [{}])[0].get("message") or {}
                raw_txt = m.get("content") or ""
                return str(raw_txt), dict(res.get("usage") or {}), dict(res.get("timings") or {}), ""
        else:
            raise

    acc_content = []
    acc_reason = []
    usage = {}
    timings = {}
    breaker_reason = ""

    with resp as r:
        ctype = (r.headers.get("Content-Type") or "").lower()
        if "text/event-stream" not in ctype:
            raw = r.read().decode("utf-8", errors="replace")
            res = json.loads(raw) if raw.strip() else {}
            m = (res.get("choices") or [{}])[0].get("message") or {}
            raw_txt = m.get("content") or ""
            return str(raw_txt), dict(res.get("usage") or {}), dict(res.get("timings") or {}), ""

        for raw_line in r:
            ln = raw_line.decode("utf-8", errors="replace").strip()
            if not ln or not ln.startswith("data:"):
                continue
            data_str = ln[5:].strip()
            if data_str == "[DONE]":
                break
            try:
                obj = json.loads(data_str)
            except Exception:
                continue
            if isinstance(obj.get("usage"), dict):
                usage.update(obj["usage"])
            if isinstance(obj.get("timings"), dict):
                timings.update(obj["timings"])
            choices = obj.get("choices") or []
            if choices and isinstance(choices[0], dict):
                delta = choices[0].get("delta") or choices[0].get("message") or {}
                c_piece = delta.get("content")
                r_piece = delta.get("reasoning_content")
                if c_piece:
                    acc_content.append(str(c_piece))
                elif r_piece:
                    acc_reason.append(str(r_piece))

            if use_breaker and acc_content:
                cur_txt = "".join(acc_content)
                if len(cur_txt) >= 16:
                    cut_pos, reason = ring0.detect_structural_collapse(cur_txt, mode=mode)
                    if cut_pos is not None and cut_pos > 0:
                        acc_content = [cur_txt[:cut_pos].rstrip()]
                        breaker_reason = reason
                        break

    final_txt = "".join(acc_content)
    return final_txt, usage, timings, breaker_reason


def _trim_loop_tail(txt, mode="normal"):
    cut_markers = [
        "[内受容の揺らぎ:",
        "[内部指針:",
        "[内側の手触り",
        "[一時焦点:",
        "[今の質感:",
        "<stance>",
        "<mood>",
        "[自分:",
        "[今の質感:",
        "[仮置き同期:",
        "[机のしおり:",
        "[既読参照:",
        "以下の応答姿勢はあなた自身の静かな方針であり",
        "[PHOTON上位チャンク",
        "[PHOTON海馬チャンク",
        "[部位共鳴:",
        "[違和感:",
        "[先回りサッカード",
        "[ふと浮かんだ資料の記憶",
        "[手元の資料メモ",
        "[思い出した記憶メモ",
        "[記憶・資料メモ",
        "[視界の空白:",
        "[記憶の食い違い:",
        "[記憶の確定同期:",
        "[共有前提",
        "[関連する持ち帰り疑問",
        "おはよう！気分はどうかな？",
        "おはよう！その気分はどうかな？",
        "そうか、その感覚は？",
        "<|im_end|>",
        "<|im_start|>",
    ]
    cut_pos = len(txt)
    for mk in cut_markers:
        idx = txt.find(mk)
        # 冒頭(idx==0)の単発タグ復唱で本文丸ごと空になるのを防ぎ、タグ部分のみ detect_and_trim_internal_leaks に剥離させる
        if idx > 0 and idx < cut_pos:
            cut_pos = idx
    trimmed = txt[:cut_pos]
    raw_lines = trimmed.splitlines(keepends=True)
    kept_raw = []
    seen_non_empty = []
    loop_cut = False
    for rln in raw_lines:
        sln = rln.strip()
        if sln:
            if (len(seen_non_empty) >= 2 and seen_non_empty[-1] == sln and seen_non_empty[-2] == sln) or (
                len(sln) >= 40 and any(sln[:40] == prev[:40] for prev in seen_non_empty)
            ):
                loop_cut = True
                break
            seen_non_empty.append(sln)
        kept_raw.append(rln)
    out_txt = txt if (not loop_cut and cut_pos == len(txt)) else "".join(kept_raw).strip()
    out_txt, _ = ring0.trim_structural_collapse(out_txt, mode=mode)
    return out_txt


# CAST_PER_STEER_METER_V1
_CAST_LABEL_MAP = {"cast_01_warm_partner": "優しさ", "cast_02_pure_ja": "純日本語", "cast_03_leap_play": "飛躍"}
def _fetch_yasakani_health(qs=""):
    import urllib.request as _ureq, json as _json
    try:
        with _ureq.urlopen(f"{LLAMA_URL}/health{qs}", timeout=2.0) as _r:
            return _json.loads(_r.read().decode("utf-8"))
    except Exception:
        return None

def _format_cast_meter(cs):
    if not isinstance(cs, dict):
        return ""
    tot = int(cs.get("total", 0) or 0)
    fired = int(cs.get("fired", 0) or 0)
    if tot <= 0:
        return ""
    overall = 100.0 * fired / tot
    parts = []
    for it in (cs.get("per") or []):
        nm = str(it.get("name", ""))
        lbl = _CAST_LABEL_MAP.get(nm, nm)
        rt = float(it.get("rate", 0.0))
        parts.append(f"{lbl}:{rt:.1f}%")
    detail = " / ".join(parts)
    return f" | CAST 合計:{overall:.1f}% [{detail}]" if detail else f" | CAST 合計:{overall:.1f}%"

# YASAKANI_GHOST_PURGE_V1
def _classify_turn_mode(text: str) -> str:
    t = (text or "").strip()
    warm_kw = (
        "甘え", "疲れ", "しんどい", "癒し", "よしよし", "ぎゅ", "抱き", "寂しい", "眠い", "褒めて", "バタバタ",
        "ゆっくり", "のんびり", "まったり", "おしゃべり", "話したい", "休もう", "一緒に",
        "こんばんわ", "こんばんは", "おはよう", "こんにちわ", "こんにちは", "ただいま", "お疲れ", "おつかれ",
    )
    tech_kw = ("電力", "冷却", "速度", "計算", "比率", "構造", "設計", "検証", "アルゴリズム", "論文", "モデル", "キャッシュ", "量子化", "どの程度", "見立て", "仮説", "比較", "仕組み", "数式", "物理", "閾値", "根拠", "ホント", "本当", "書いてあった")
    w = sum(1 for k in warm_kw if k in t)
    c = sum(1 for k in tech_kw if k in t)
    if w > 0 and c == 0:
        return "warm"
    if c > 0 and w == 0:
        return "tech"
    if w > c:
        return "warm"
    if c > w:
        return "tech"
    return "neutral"

# PHOTON_UPPER_FOLD_V2
PHOTON_MAX_CHUNKS = 4
def _build_photon_fold_entry(turn_no, u_msg, a_msg, user_call=""):
    ut = re.sub(r"\s+", " ", str(u_msg.get("display", u_msg.get("content", "")))).strip()
    at = re.sub(r"\s+", " ", str(a_msg.get("display", a_msg.get("content", "")))).strip()
    md, sac = u_msg.get("turn_mode", "neutral"), bool(u_msg.get("was_saccade") or u_msg.get("had_saccade"))
    qs = (ut[:42] + "…") if len(ut) > 42 else ut
    uc_pat = rf"^{re.escape(user_call)}[、,，\s]*" if user_call else ""
    ss = [re.sub(uc_pat, "", s).strip() if uc_pat else s.strip() for s in re.split(r"(?<=[。！？])", at)]
    ls = [s for s in ss if len(s) >= 16]
    p1 = ("なので", "だから", "結論", "一番の理由", "見立ては", "整理すると", "言い切る")
    p2 = ("見当たりません", "見当たらない", "記述がない", "記載はない", "記載がない", "書かれていない", "書かれていません", "裏付けられません")
    cl = next((s for s in ls if any(k in s for k in p1)), None) or next((s for s in ls if any(k in s for k in p2)), None) or (ls[0] if ls else (ss[0] if ss else at))
    cs = (cl[:68] + "…") if len(cl) > 68 else cl
    has_lim = any(k in at for k in p2 + ("数値はない", "数値がない", "未記載", "裏付けは"))
    tg = ["出典参照済" if sac else "資料未参照"]
    if has_lim: tg.append("未実測/資料未記載")
    if any(k in at for k in ("条件", "前提", "仮定", "依存", "次第", "場合")): tg.append("前提・条件依存")
    if (not sac) and any(k in at for k in ("資料", "論文")): tg.append("資料言及")
    if md == "warm": tg.append("親和・休息文脈")
    elif (not has_lim) and md == "tech": tg.append("一般知識/定性見立て")
    tg.append("推測補完禁止")
    return f"・T{turn_no}[{md}] 問:「{qs}」→ 要点:「{cs}」\n  境界: [{' / '.join(tg)}]", {"sac": sac, "lim": has_lim, "md": md}
def _build_photon_chunk_messages(chunks):
    out = []
    for i, c in enumerate(chunks, 1):
        cid, tr, body = (c.get("chunk_id", i), c.get("turn_range", f"#{i}"), "\n".join(c.get("lines") or [])) if isinstance(c, dict) else (i, f"#{i}", str(c))
        out.append({"role": "user", "content": f"[PHOTON海馬チャンク#{cid} ({tr} / 不変要約・推測補完禁止)]\n{body}"})
        out.append({"role": "assistant", "content": f"海馬チャンク#{cid}の要点と境界条件を保持した。"})
    return out
def _maybe_fold_photon_chunks(state, cur_mode, cur_extra_chars=0):
    hist = state.get("history") or []
    fidx, chunks, arch = int(state.get("photon_fold_idx", 0) or 0), list(state.get("photon_folded_chunks") or []), list(state.get("photon_archived_chunks") or [])
    if len(hist) == 0 or fidx > len(hist) or (fidx % 2) != 0:
        state["photon_fold_idx"], state["photon_folded_chunks"], state["photon_archived_chunks"] = 0, [], []
        return ""
    target = len(hist) - 4
    unfolded_t = (target - fidx) // 2
    if unfolded_t < 2: return ""
    lpt = int(state.get("last_prompt_tokens", 0) or 0)
    cc_len = sum(len("\n".join(c.get("lines") or [])) if isinstance(c, dict) else len(str(c)) for c in chunks)
    l01_len = sum(len(str(m.get("content", ""))) for m in (state.get("session_prefix_l0_l1") or []))
    ac = l01_len + sum(len(h.get("content", "")) for h in hist[fidx:]) + cc_len + cur_extra_chars
    if bool(state.get("daytime_append_only", True)):
        # Ver.9.0: 全バックエンド共通で ENGINE_MAX_CTX (既定8192) へ安全弁を自動連動（超過クラッシュを物理防止）
        _ctx_tok_lim = int(ENGINE_MAX_CTX * 0.72)
        _ctx_chr_lim = int(ENGINE_MAX_CTX * 1.85)
        trig = (
            f"CTX連動安全弁({unfolded_t}T/{lpt or ac}/上限{ENGINE_MAX_CTX})"
            if (unfolded_t >= 2 and (lpt >= _ctx_tok_lim or ac >= _ctx_chr_lim))
            else ""
        )
    else:
        trig = f"複合({unfolded_t}T/{lpt or ac})" if (unfolded_t >= 3 and (lpt >= 3500 or ac >= 8500)) else (f"安全弁({unfolded_t}T/{lpt})" if (unfolded_t >= 2 and lpt >= 4500) else "")
    if not trig: return ""
    lines, flags = [], []
    _fold_uc = get_identity_cfg(state).get("user_call", "")
    for i in range(fidx, target, 2):
        if i + 1 < len(hist):
            ln, fl = _build_photon_fold_entry((i // 2) + 1, hist[i], hist[i + 1], user_call=_fold_uc)
            lines.append(ln); flags.append(fl)
    if not lines: return ""
    for h in hist[target:]:
        if h.get("role") == "user" and h.get("display") is not None and h.get("content") != h.get("display"):
            if h.get("had_saccade"): h["was_saccade"] = True
            h["content"], h["had_saccade"] = h["display"], False
    cid = (chunks[-1].get("chunk_id", len(chunks)) if (chunks and isinstance(chunks[-1], dict)) else len(chunks)) + 1
    t1, t2 = (fidx // 2) + 1, (target // 2)
    has_src, has_lim = any(f["sac"] for f in flags), any(f["lim"] for f in flags)
    dom = "record" if (has_src or has_lim) else ("memory" if any(f["md"] == "warm" for f in flags) else "knowledge")
    _joined = "\n".join(lines)
    _, _src_g, _, _sc_g = _infer_ltm_meta(_joined, domain=dom)
    _sc_f = "user" if dom == "memory" else _sc_g
    chunks.append({
        "chunk_id": cid,
        "turn_range": f"T{t1}-T{t2}",
        "lines": lines,
        "meta": {
            "has_source": has_src,
            "has_limit": has_lim,
            "suggested_domain": dom,
            "source": _src_g,
            "scope": _sc_f,
            "recall_hits": 0,
            "last_hit_turn": 0,
            "keywords": _extract_photon_chunk_keywords(lines),
        },
    })
    while len(chunks) > PHOTON_MAX_CHUNKS: arch.append(chunks.pop(0))
    state["photon_fold_idx"], state["photon_folded_chunks"], state["photon_archived_chunks"] = target, chunks, arch[-20:]
    # Ver.10.3: 折畳み時は hist[target:] も display へ剥離されるため、既読ポインタを全クリアしダングリング参照を物理防止
    state["seen_chunk_turns"] = {}
    # 折畳み時の思考軸引継ぎ: 基準(base)以外の軸なら2極差分エッジの再注入予約を立てる（赤い床はL0不変）
    _aff_f = ring0.ensure_affection_state(state)
    if _aff_f.get("mode", "base") != "base":
        _aff_f["force_edge_stamp"] = True
    return f"{trig}→海馬#{cid}(T{t1}-T{t2}/計{len(chunks)}枠)"
# PHOTON_GLYMPHATIC_STEP2_V1
_PHOTON_KW_STOP = {
    "要点", "境界", "出典", "参照", "参照済", "資料", "未参照", "未実測", "未記載",
    "前提", "条件", "依存", "一般", "知識", "一般知識", "定性", "見立て", "定性見立て",
    "推測", "補完", "禁止", "推測補完禁止", "親和", "休息", "文脈", "先輩", "理由",
    "結論", "整理", "場合", "可能", "確認", "内容", "必要", "状態", "問題", "結果",
    "neutral", "tech", "warm",
}


def _extract_photon_chunk_keywords(lines, max_kw=16):
    raw_text = "\n".join(str(x) for x in (lines or []))
    cleaned = re.sub(r"境界:\s*\[[^\]]*\]", " ", raw_text)
    cleaned = re.sub(r"T\d+\[(?:neutral|tech|warm)\]", " ", cleaned)
    found = []
    seen = set()
    for pat in (r"[A-Za-z][A-Za-z0-9_\-\.]{2,}", r"[ァ-ヶー]{3,}", r"[一-龥]{2,8}"):
        for m in re.findall(pat, cleaned):
            tok = m.strip(".-_")
            low = tok.lower()
            if len(tok) < 2 or tok in _PHOTON_KW_STOP or low in _PHOTON_KW_STOP:
                continue
            if low not in seen:
                seen.add(low)
                found.append(tok)
                if len(found) >= max_kw:
                    return found
    return found


def _update_photon_recall_hits(state, user_text, reply_text="", turn_no=0):
    folded = state.get("photon_folded_chunks") or []
    archived = state.get("photon_archived_chunks") or []
    if not folded and not archived:
        return ""
    probe = f"{user_text or ''}\n{reply_text or ''}"
    if not probe.strip():
        return ""
    hits_log = []
    seen_ids = set()
    for c in list(folded) + list(archived):
        if not isinstance(c, dict):
            continue
        cid = c.get("chunk_id")
        if cid in seen_ids:
            continue
        seen_ids.add(cid)
        meta = c.setdefault("meta", {})
        kws = meta.get("keywords") or _extract_photon_chunk_keywords(c.get("lines") or [])
        meta["keywords"] = kws
        if turn_no and int(meta.get("last_hit_turn", 0) or 0) == int(turn_no):
            continue
        score = 0
        for kw in kws:
            if re.fullmatch(r"[A-Za-z0-9_\-\.]+", kw):
                if re.search(r"(?<![A-Za-z0-9_])" + re.escape(kw) + r"(?![A-Za-z0-9_])", probe, re.I):
                    score += 2 if (len(kw) >= 4 or kw.isupper()) else 1
            elif kw in probe:
                score += 1
            if score >= 2:
                break
        if score >= 2:
            meta["recall_hits"] = int(meta.get("recall_hits", 0) or 0) + 1
            meta["last_hit_turn"] = int(turn_no or 0)
            hits_log.append(f"#{cid}(x{meta['recall_hits']})")
    return f"海馬再引用:{','.join(hits_log)}" if hits_log else ""


def _run_glymphatic_wash(state):
    raw_chunks = list(state.get("photon_folded_chunks") or []) + list(state.get("photon_archived_chunks") or [])
    all_chunks = []
    seen_ids = set()
    for c in raw_chunks:
        if not isinstance(c, dict):
            continue
        cid = c.get("chunk_id", id(c))
        if cid in seen_ids:
            continue
        seen_ids.add(cid)
        all_chunks.append(c)

    promoted, retained, washed = [], [], []
    for c in all_chunks:
        meta = c.setdefault("meta", {})
        if not meta.get("keywords"):
            meta["keywords"] = _extract_photon_chunk_keywords(c.get("lines") or [])
        hits = int(meta.get("recall_hits", 0) or 0)
        has_src = bool(meta.get("has_source"))
        has_lim = bool(meta.get("has_limit"))
        reasons = []
        if hits >= 2:
            reasons.append(f"再引用x{hits}")
        if has_src:
            reasons.append("出典あり")
        if has_lim:
            reasons.append("境界条件")
        can_wash_del, lock_rsn = ring0.can_delete_memory_record(
            {"text": " ".join(c.get("lines") or [])[:80], "weight": meta.get("weight", "light"), "is_core": bool(meta.get("is_core", False)), "status": "promoted"},
            user_confirmed=False,
        )
        if reasons:
            c["_wash_reason"] = "/".join(reasons)
            promoted.append(c)
        elif not can_wash_del:
            c["_wash_reason"] = f"削除ロック保護({lock_rsn})"
            retained.append(c)
        elif hits == 1:
            c["_wash_reason"] = "再引用x1(保留)"
            retained.append(c)
        else:
            c["_wash_reason"] = "洗浄廃棄"
            washed.append(c)

    promoted.sort(
        key=lambda x: (
            int((x.get("meta") or {}).get("recall_hits", 0) or 0),
            1 if (x.get("meta") or {}).get("has_source") else 0,
            1 if (x.get("meta") or {}).get("has_limit") else 0,
        ),
        reverse=True,
    )

    def _fmt(chunks, lim):
        out = []
        for c in chunks[:lim]:
            meta = c.get("meta") or {}
            sc_jp = "基本" if meta.get("scope", "base") == "base" else "ユーザー"
            dom = meta.get("suggested_domain", "knowledge")
            rsn = c.get("_wash_reason", "")
            body = " / ".join(str(x).replace("\n", " ")[:110] for x in (c.get("lines") or [])[:2])
            out.append(f"- [#{c.get('chunk_id')} {c.get('turn_range', '')} | {dom}/{sc_jp} | {rsn}] {body}")
        return "\n".join(out)

    summary = {
        "total": len(all_chunks),
        "promoted": len(promoted),
        "retained": len(retained),
        "washed": len(washed),
    }
    return {
        "total": len(all_chunks),
        "promoted": promoted,
        "retained": retained,
        "washed": washed,
        "promoted_block": _fmt(promoted, 4),
        "retained_block": _fmt(retained, 2),
        "summary": summary,
    }


def _attach_quarantine_meta(txt, wash_result, state):
    dom, src, ver, sc = _infer_ltm_meta(txt)
    best_chunk, best_score = None, 0
    for c in (wash_result.get("promoted") or []) + (wash_result.get("retained") or []):
        meta = c.get("meta") or {}
        kws = meta.get("keywords") or _extract_photon_chunk_keywords(c.get("lines") or [])
        score = 0
        for kw in kws:
            if re.fullmatch(r"[A-Za-z0-9_\-\.]+", kw):
                if re.search(r"(?<![A-Za-z0-9_])" + re.escape(kw) + r"(?![A-Za-z0-9_])", txt, re.I):
                    score += 2 if (len(kw) >= 4 or kw.isupper()) else 1
            elif kw in txt:
                score += 1
        if score > best_score:
            best_score, best_chunk = score, c

    hits = 0
    q_tag = "nrem"
    if best_chunk and best_score >= 2:
        meta = best_chunk.get("meta") or {}
        hits = int(meta.get("recall_hits", 0) or 0)
        q_tag = str(best_chunk.get("_wash_reason", "nrem"))
        if dom == "knowledge" and meta.get("suggested_domain") in ("record", "memory"):
            dom = meta["suggested_domain"]
            dom, src, ver, sc = _infer_ltm_meta(txt, domain=dom, source=meta.get("source", ""))
        elif src in ("", "参照資料", "一般原理", "対話") and meta.get("source"):
            src = meta["source"]

    if dom == "memory":
        sc = "user"

    return {
        "domain": dom,
        "source": src,
        "verified": ver,
        "scope": sc,
        "recall_hits": hits,
        "quarantine_tag": q_tag,
    }


def _format_engine_kv_info(tm):
    """Ver.9.0 全バックエンド共通KV・折畳み表示（llama.cpp / OpenAI互換 / YASAKANI 統一）"""
    pt_raw = tm.get("prompt_tokens")
    det = tm.get("prompt_tokens_details") if isinstance(tm.get("prompt_tokens_details"), dict) else {}
    cached = tm.get("cache_n", det.get("cached_tokens"))
    new_n = tm.get("prompt_n")
    if pt_raw is None and isinstance(cached, int) and isinstance(new_n, int):
        pt_raw = cached + new_n
    pt = pt_raw if pt_raw is not None else (new_n if new_n is not None else "-")
    if new_n is None and isinstance(pt, int) and isinstance(cached, int):
        new_n = max(0, pt - cached)
    ct = tm.get("completion_tokens", tm.get("predicted_n", "-"))
    rt = tm.get("reasoning_tokens")
    rt_s = f"(思考:{rt})" if (isinstance(rt, int) and rt > 0) else ""
    cm = _format_cast_meter(tm.get("cast_stats"))
    kv_s = f" (再利用:{cached}/新規:{new_n})" if cached is not None else ""
    tps = tm.get("tok_per_sec")
    tps_s = f" ({tps:.1f} tok/s)" if isinstance(tps, (int, float)) and tps > 0 else ""
    _pfs = tm.get("photon_fold")
    pf_s = f" | 階層折畳:{_pfs}" if _pfs else ""
    eng_lbl = ENGINE_BACKEND.upper()
    return f"{eng_lbl} ({LLAMA_URL}) / 入力:{pt}{kv_s} 生成:{ct}{rt_s}{tps_s}{cm}{pf_s}"


def _build_chat_payload(msgs, temp, top_p, max_tok=None, use_slot=True, stop=None, lane="chat", grammar=None):
    """Ver.10.9 バックエンド別ペイロード構築（GBNF grammar対応・max_tok=None時は出力無制限）"""
    stop_4 = list(stop or ["[今の質感:", "[自分:", "[相手:", "\nHuman:"])[:4]
    pl = {
        "model": ENGINE_MODEL,
        "messages": msgs,
        "temperature": float(temp),
        "top_p": float(top_p),
        "stop": stop_4,
        "stream": False,
    }
    if max_tok is not None and int(max_tok) > 0:
        pl["max_tokens"] = int(max_tok)
    _en_think = (os.environ.get("ENGINE_THINKING") or os.environ.get("YASAKANI_THINKING") or "0").strip() == "1"
    if ENGINE_BACKEND == "yasakani":
        is_chat = (lane == "chat") and bool(use_slot)
        pl["chat_template_kwargs"] = {"enable_thinking": _en_think}
        if os.environ.get("YASAKANI_CACHE_PROMPT", "1").strip() != "0":
            pl["cache_prompt"] = is_chat
        if is_chat and LLAMA_ID_SLOT is not None:
            pl["id_slot"] = LLAMA_ID_SLOT
    elif ENGINE_BACKEND == "llama_cpp":
        is_chat = (lane == "chat") and bool(use_slot)
        pl["cache_prompt"] = is_chat
        pl["repeat_penalty"] = float(os.environ.get("ENGINE_REPEAT_PENALTY", "1.0"))
        _tk_raw = os.environ.get("ENGINE_TOP_K", "64").strip()
        if _tk_raw.isdigit() and int(_tk_raw) > 0:
            pl["top_k"] = int(_tk_raw)
        if _en_think:
            pl["chat_template_kwargs"] = {"enable_thinking": True}
        else:
            pl["reasoning_effort"] = "none"
        if is_chat and LLAMA_CHAT_SLOT is not None:
            pl["id_slot"] = LLAMA_CHAT_SLOT
        elif (not is_chat) and LLAMA_BG_SLOT is not None:
            pl["id_slot"] = LLAMA_BG_SLOT
    if grammar and ENGINE_BACKEND in ("llama_cpp", "yasakani"):
        pl["grammar"] = str(grammar)
    # openai / lmstudio / ollama は純粋 OpenAI 互換フィールドのみ送信（400エラー防止）
    return pl


def call_llm(msgs, samp, use_slot=True, mode="normal", solo=False, gear_num=None, use_breaker=True, grammar=None):
    lane = "chat" if (mode == "normal" and use_slot) else "bg"
    raw_mt = samp.get("max_tokens")
    if use_breaker:
        max_tok = _resolve_output_budget(msgs, mode=mode, gear_num=gear_num, solo=solo, raw_max_tok=raw_mt)
    else:
        max_tok = int(raw_mt) if (raw_mt is not None and int(raw_mt) > 0) else None
    if mode == "normal":
        temp = min(float(samp["temperature"]), 0.84)
    else:
        temp = float(samp["temperature"])

    # Ver.9.1 全バックエンド統一: 通常会話は真のSYS:0文字、睡眠・夢・検証のみ日本語厳守を付与
    if msgs:
        msgs = [dict(m) for m in msgs]
        if mode != "normal":
            _jp_guard = "\n【言語厳守】必ず自然な日本語のみで出力すること（簡体字・中国語・韓国語の混入は絶対禁止）。"
            if msgs[0].get("role") == "system":
                msgs[0]["content"] = (msgs[0].get("content") or "") + _jp_guard
            else:
                msgs.insert(0, {"role": "system", "content": _jp_guard.strip()})

    pl = _build_chat_payload(msgs, temp=temp, top_p=float(samp["top_p"]), max_tok=max_tok, use_slot=use_slot, lane=lane, grammar=grammar)

    _stream_env = os.environ.get("ENGINE_STREAM", "").strip()
    _use_stream = bool(use_breaker) and (not grammar) and (
        (_stream_env == "1") or (_stream_env != "0" and ENGINE_BACKEND != "yasakani")
    )

    _cast_stats = None
    _poll_cast = (ENGINE_BACKEND == "yasakani" and mode == "normal" and os.environ.get("YASAKANI_CAST_METER", "0").strip() == "1")
    _breaker_reason = ""
    _t_infer0 = time.perf_counter()
    with acquire_llm_slot(lane=lane, solo=solo):
        if _poll_cast:
            _fetch_yasakani_health("?reset_cast=1")
        if _use_stream:
            txt, _usage, _timings, _breaker_reason = post_chat_stream(
                f"{LLAMA_URL}/v1/chat/completions", pl, mode=mode, use_breaker=True
            )
            meta = dict(_usage)
            meta.update(_timings)
        else:
            res = post_json(f"{LLAMA_URL}/v1/chat/completions", pl)
            m = res["choices"][0]["message"]
            raw_txt = m.get("content") or ""
            txt = str(raw_txt)
            meta = dict(res.get("usage") or {})
            if isinstance(res.get("timings"), dict):
                meta.update(res.get("timings"))
        if _poll_cast:
            _h = _fetch_yasakani_health()
            if isinstance(_h, dict) and int(_h.get("cast_total", 0) or 0) > 0:
                _cast_stats = {"fired": int(_h.get("cast_fired", 0)), "total": int(_h.get("cast_total", 0)), "per": _h.get("cast_per_steer") or []}
    _infer_sec = max(0.001, round(time.perf_counter() - _t_infer0, 3))

    meta["infer_sec"] = _infer_sec
    if _breaker_reason:
        meta["breaker_cut"] = _breaker_reason
    _eng_tps = meta.get("predicted_per_second")
    _comp_tok = meta.get("completion_tokens", meta.get("predicted_n"))
    if isinstance(_eng_tps, (int, float)) and _eng_tps > 0:
        meta["tok_per_sec"] = round(float(_eng_tps), 1)
    elif isinstance(_comp_tok, int) and _comp_tok > 0:
        meta["tok_per_sec"] = round(_comp_tok / _infer_sec, 1)
    if _cast_stats is not None:
        meta["cast_stats"] = _cast_stats
        _cm_line = _format_cast_meter(_cast_stats)
        if _cm_line: print(f"[CAST計器]{_cm_line}", flush=True)
    if use_breaker:
        return _trim_loop_tail(txt, mode=mode), meta
    return txt, meta


# VER91_ONEPASS_HIGH_SPEED_GEAR
import pathlib as _gear_pathlib
_GEAR_LOG_PATH = _gear_pathlib.Path(MEMORY_DIR) / "gear_log.jsonl"
_GEAR1_GREET_RE = re.compile(
    r"^(?:おはよ|こんにち[はわ]|こんばん[はわ]|やあ|ねえ|ただいま|お疲れ|おつかれ|ありがとう|了解|わかった|分かった|おやすみ|よし|眠い|疲れた|しんどい|よしよし|甘え|ゆっくり|のんびり|まったり|おしゃべり)"
)


def _parse_gear_request(raw_text: str, ui_override: str = "auto"):
    """
    Ver.9.9 2ギア1パス解析（旧Gear3/deep_1passの残骸を撤去）:
    - [即]/[g1] -> Gear 1 (爆速即応: 検索省略)
    - [通常]/[g2]（旧 [熟考]/[g3] 互換含む） -> Gear 2 (標準1パス鏡: サッカード＋L0/L1凍結KV維持)
    """
    t = (raw_text or "").strip()
    ov = str(ui_override or "auto").strip().lower()
    manual = False
    forced = None
    tag_map = {
        "[即]": 1, "[g1]": 1, "［即］": 1,
        "[通常]": 2, "[g2]": 2, "［通常］": 2,
        "[熟考]": 2, "[g3]": 2, "[合議]": 2, "［熟考］": 2, "［合議］": 2,
    }
    low = t.lower()
    for tag, g in tag_map.items():
        if low.startswith(tag):
            forced = g
            manual = True
            t = t[len(tag):].strip()
            break
    if forced is None and ov in ("1", "2", "3", "g1", "g2", "g3"):
        forced = 1 if ov[-1] == "1" else 2
        manual = True
    return t or raw_text, forced, manual


def _select_thought_gear(clean_text: str, turn_mode: str, forced_gear, manual: bool):
    if forced_gear == 1:
        return 1, "手動指定(⚡爆速即応・検索省略)", True
    if forced_gear == 2:
        return 2, "手動指定(🧭標準1パス鏡)", True

    t = (clean_text or "").strip()
    is_repair = any(rx.search(t) for rx in ring0.B1_CORRECTION_GROUPS.values())
    has_q = ("?" in t) or ("？" in t)
    if (
        (not is_repair)
        and turn_mode != "tech"
        and len(t) <= 45
        and (not has_q)
        and (turn_mode == "warm" or bool(_GEAR1_GREET_RE.search(t)))
    ):
        return 1, "自動判定: 短文・挨拶位相 → ⚡爆速即応(検索省略)", False

    return 2, "自動判定: 標準1パス鏡（L0/L1凍結KV維持）", False


# DEV_RECORDER_CONSOLE_V84
def _read_gear_log_tail(limit: int = 80):
    if not _GEAR_LOG_PATH.is_file():
        return [], 0, 0
    raw_lines = _GEAR_LOG_PATH.read_text(encoding="utf-8", errors="replace").splitlines()
    rows = []
    for ln in raw_lines[-max(1, int(limit)):]:
        ln = ln.strip()
        if not ln:
            continue
        try:
            rows.append(json.loads(ln))
        except Exception:
            continue
    fsize = _GEAR_LOG_PATH.stat().st_size
    return rows, len(raw_lines), fsize


DEV_HTML_PAGE = r"""<!doctype html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>半感情AI 開発者テレメトリ＆記録室 (/dev)</title>
<style>
  :root { --bg:#0d1017; --card:#161b26; --line:#283144; --text:#e6edf7; --sub:#93a3bc; --acc:#3b82f6; --ok:#34d399; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); padding:14px 18px; }
  header { display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; padding-bottom:10px; border-bottom:1px solid var(--line); margin-bottom:12px; }
  h1 { margin:0; font-size:15px; display:flex; align-items:center; gap:8px; }
  .badge { font-size:11px; padding:2px 8px; border-radius:999px; background:#1e293b; color:#93c5fd; border:1px solid #334155; }
  .badge.ok { color:#6ee7b7; border-color:#065f46; background:#064e3b; }
  .top-grid { display:grid; grid-template-columns:1.35fr 1fr; gap:12px; margin-bottom:12px; }
  .card { background:var(--card); border:1px solid var(--line); border-radius:10px; padding:12px; }
  .card h2 { margin:0 0 8px; font-size:12.5px; color:var(--sub); display:flex; justify-content:space-between; align-items:center; }
  .row { display:flex; gap:9px; align-items:center; flex-wrap:wrap; margin-bottom:7px; }
  input[type="text"] { background:#0b0e14; color:var(--text); border:1px solid var(--line); border-radius:7px; padding:6px 9px; font-size:12.5px; font-family:inherit; }
  button, a.btn { border:none; border-radius:7px; padding:6px 11px; font-size:12px; font-weight:600; cursor:pointer; color:#fff; background:var(--acc); text-decoration:none; display:inline-flex; align-items:center; gap:4px; }
  button.ok, a.btn.ok { background:#059669; }
  button.sub, a.btn.sub { background:#293448; color:#dbeafe; }
  button.warn { background:#7f1d1d; color:#fecaca; }
  .kpi-grid { display:grid; grid-template-columns:repeat(6, 1fr); gap:8px; }
  .kpi { background:#0f141e; border:1px solid #222b3d; border-radius:8px; padding:8px 10px; }
  .kpi-lbl { font-size:11px; color:var(--sub); }
  .kpi-val { font-size:15px; font-weight:700; margin-top:2px; font-family:ui-monospace,Consolas,monospace; }
  .ss-mini { display:grid; grid-template-columns:repeat(5, 1fr); gap:6px; margin-top:8px; }
  .ss-chip { background:#0f141e; border:1px solid #222b3d; border-radius:7px; padding:5px 7px; font-size:11px; color:#cbd5e1; }
  .tbl-wrap { overflow-x:auto; max-height:58vh; overflow-y:auto; border:1px solid var(--line); border-radius:9px; background:var(--card); }
  table { width:100%; border-collapse:collapse; font-size:11.8px; }
  th { position:sticky; top:0; background:#1e2636; color:#cbd5e1; text-align:left; padding:7px 8px; border-bottom:1px solid var(--line); white-space:nowrap; }
  td { padding:6px 8px; border-bottom:1px solid #1f2737; vertical-align:top; }
  tr:hover td { background:#1c2434; }
  .mono { font-family:ui-monospace,Consolas,monospace; white-space:nowrap; }
  .excerpt { max-width:270px; color:#cbd5e1; word-break:break-all; }
  @media (max-width:980px){ .top-grid{grid-template-columns:1fr;} .kpi-grid{grid-template-columns:repeat(2,1fr);} .ss-mini{grid-template-columns:repeat(2,1fr);} }
</style>
</head>
<body>
  <header>
    <h1>半感情AI 開発者テレメトリ＆記録室 (/dev) <span class="badge" id="engBadge">-</span> <span class="badge ok" id="syncBadge">自動同期ON</span></h1>
    <div class="row" style="margin:0;">
      <label style="font-size:12px;color:#93a3bc;cursor:pointer;"><input type="checkbox" id="autoPollChk" checked> 2秒自動更新</label>
      <a class="btn sub" href="/" target="_blank">ユーザー画面 (/)</a>
      <a class="btn ok" href="/api/dev/export?format=jsonl">JSONL保存 (gear_log)</a>
      <a class="btn sub" href="/api/dev/export?format=bundle">状態+ログ一括JSON</a>
      <button type="button" class="warn" onclick="clearGearLog()">記録クリア</button>
    </div>
  </header>
  <div class="top-grid">
    <div class="card">
      <h2><span>実験ラベル＆検証トグル（記録取り用・世界線撤去済）</span><span id="tagStatus" style="font-size:11px;color:#6ee7b7;"></span></h2>
      <div class="row">
        <span style="font-size:12px;color:#93a3bc;">実験ラベル:</span>
        <input id="expTagIn" type="text" placeholder="例: exp02_reverse_phase_mood" style="flex:1;min-width:160px;">
        <button type="button" onclick="saveExpTag()">ラベル適用</button>
      </div>
      <div class="row" style="margin-bottom:0;">
        <label style="font-size:12px;color:#cbd5e1;cursor:pointer;"><input id="devEarChk" type="checkbox" onchange="setMitsumeEar(this.checked)"> 耳の小脳 (Mitsume)</label>
        <label style="font-size:12px;color:#cbd5e1;cursor:pointer;"><input id="devAppendChk" type="checkbox" onchange="setAppendOnly(this.checked)"> 昼間無改ざん追記</label>
        <label style="font-size:12px;color:#cbd5e1;cursor:pointer;"><input id="devStickyChk" type="checkbox" onchange="setEphemeralSticky(this.checked)"> 消える付箋レーン (Qwen4/#99向け)</label>
      </div>
      <div class="ss-mini" id="devAxisRow"></div>
    </div>
    <div class="card">
      <h2><span>現在の内部サマリ（物理3軸ガバナー＆状態）</span><span id="logCountBadge" class="badge">0 turns</span></h2>
      <div class="kpi-grid">
        <div class="kpi"><div class="kpi-lbl">直近KV率</div><div class="kpi-val" id="k_kv">-</div></div>
        <div class="kpi"><div class="kpi-lbl">平均 tok/s</div><div class="kpi-val" id="k_tps">-</div></div>
        <div class="kpi"><div class="kpi-lbl">B1位相</div><div class="kpi-val" id="k_b1">-</div></div>
        <div class="kpi"><div class="kpi-lbl">疲労 / 飛出</div><div class="kpi-val" id="k_fat">-</div></div>
        <div class="kpi"><div class="kpi-lbl">構え</div><div class="kpi-val" id="k_rel">-</div></div>
        <div class="kpi"><div class="kpi-lbl">平均応答秒</div><div class="kpi-val" id="k_sec">-</div></div>
      </div>
    </div>
  </div>
  <div class="tbl-wrap">
    <table>
      <thead>
        <tr><th>#</th><th>時刻</th><th>実験タグ</th><th>Gear / 速度</th><th>KV / 記憶</th><th>物理軸イベント</th><th>構え</th><th>飛出 / 空白</th><th>バルブ / 漏洩</th><th>発話 → 返答抜粋</th></tr>
      </thead>
      <tbody id="logTbody"><tr><td colspan="10" style="color:#93a3bc;text-align:center;padding:18px;">読み込み中...</td></tr></tbody>
    </table>
  </div>
<script>
let LAST_HASH = '';
function esc(s){ return String(s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;'); }
async function fetchTelemetry(force=false){
  if(!force && !document.getElementById('autoPollChk').checked) return;
  try{
    const r = await fetch('/api/dev/telemetry?limit=100');
    const d = await r.json();
    const sig = `${d.total_rows}_${d.file_bytes}_${d.turn_counter}_${d.exp_tag}_${d.mitsume_ear}_${d.append_only}_${d.ephemeral_sticky}_${d.floor}_${d.fatigue}_${d.drift}_${d.b1_phase}_${d.seen_chunks}_${d.affection_mode}`;
    if(!force && sig === LAST_HASH) return;
    LAST_HASH = sig;
    document.getElementById('engBadge').textContent = `${(d.engine_backend||'').toUpperCase()} (${d.sanctuary_active ? "聖域2枠+" : "単一枠"} slots=${d.parallel_slots})`;
    document.getElementById('logCountBadge').textContent = `${d.total_rows} turns (${(d.file_bytes/1024).toFixed(1)} KB)`;
    const tagIn = document.getElementById('expTagIn');
    if(document.activeElement !== tagIn) tagIn.value = d.exp_tag || '';
    document.getElementById('devEarChk').checked = Boolean(d.mitsume_ear);
    document.getElementById('devAppendChk').checked = Boolean(d.append_only);
    document.getElementById('devStickyChk').checked = Boolean(d.ephemeral_sticky);
    const axRow = document.getElementById('devAxisRow');
    axRow.innerHTML = [
      `<div class="ss-chip"><b>① 疲労</b> ${Math.round(Number(d.fatigue ?? 0)*100)}%</div>`,
      `<div class="ss-chip"><b>② 飛出</b> ${Number(d.drift ?? 0).toFixed(2)}</div>`,
      `<div class="ss-chip"><b>③ 既読枠</b> ${Number(d.seen_chunks ?? 0)}件</div>`,
      `<div class="ss-chip"><b>B1</b> ${esc(d.b1_phase || 'normal')}</div>`,
      `<div class="ss-chip"><b>赤い床</b> ${esc(d.love_form || d.floor || '愛着')}</div>`,
    ].join('');
    const rows = d.rows || [];
    const last = rows.length ? rows[rows.length-1] : null;
    const tpsRows = rows.filter(x => x.tok_per_sec != null && Number(x.tok_per_sec) > 0);
    document.getElementById('k_kv').textContent = (last && last.kv_cache_ratio != null) ? `${(last.kv_cache_ratio*100).toFixed(1)}%` : '-';
    document.getElementById('k_tps').textContent = tpsRows.length ? `${(tpsRows.reduce((a,x)=>a+Number(x.tok_per_sec),0)/tpsRows.length).toFixed(1)}` : '-';
    document.getElementById('k_b1').textContent = d.b1_phase || 'normal';
    document.getElementById('k_fat').textContent = `${Math.round(Number(d.fatigue ?? 0)*100)}% / ${Number(d.drift ?? 0).toFixed(2)}`;
    document.getElementById('k_rel').textContent = `${d.affection_mode || '明晰×切磋'}`;
    document.getElementById('k_sec').textContent = rows.length ? `${(rows.reduce((a,x)=>a+Number(x.sec||0),0)/rows.length).toFixed(2)}s` : '-';
    const tb = document.getElementById('logTbody');
    if(!rows.length){ tb.innerHTML = '<tr><td colspan="10" style="color:#93a3bc;text-align:center;padding:18px;">記録はまだありません。</td></tr>'; return; }
    tb.innerHTML = rows.slice().reverse().map((x, idx) => {
      const no = d.total_rows - idx;
      const kv = x.kv_cache_ratio != null ? `${(x.kv_cache_ratio*100).toFixed(1)}%` : '-';
      const kvColor = (x.kv_cache_ratio != null && x.kv_cache_ratio >= 0.85) ? '#34d399' : ((x.kv_cache_ratio === 0) ? '#fbbf24' : '#e6edf7');
      const tpsTxt = (x.tok_per_sec != null && Number(x.tok_per_sec) > 0) ? ` (${Number(x.tok_per_sec).toFixed(1)}t/s)` : '';
      const memInfo = `${x.recalled_ltm_count ? ' 記:'+x.recalled_ltm_count : ''}${x.seen_ptr_hits ? ' 圧x'+x.seen_ptr_hits : ''}`;
      const leakCnt = (x.cn_leak_count || 0) + ((x.leak_flags || []).length);
      const evTxt = (x.gov_events && x.gov_events.length) ? x.gov_events.join(' / ') : '巡航';
      return `<tr>
        <td class="mono">T${String(no).padStart(2,'0')}</td>
        <td class="mono">${esc(String(x.ts||'').slice(11,19))}</td>
        <td class="mono" style="color:#93c5fd;">${esc(x.exp_tag||'-')}</td>
        <td class="mono">G${esc(x.gear)} / ${Number(x.sec||0).toFixed(2)}s${tpsTxt}</td>
        <td class="mono" style="color:${kvColor};font-weight:700;">${kv}${memInfo}</td>
        <td class="mono">${esc(evTxt)}</td>
        <td>${esc(x.mood_expr || x.affection_mode || '-')}</td>
        <td class="mono">${Number(x.drift_after??0).toFixed(2)} / 飛:${x.drift_count||0}${x.gap_mirror?' 🕳':''}</td>
        <td class="mono" style="color:${leakCnt?'#f87171':(x.abacus_fixed?'#34d399':'#93a3bc')};">${esc(x.valve_delivery||'none')}${x.abacus_fixed?' 🧮':''}${leakCnt?' !'+leakCnt:''}</td>
        <td class="excerpt"><div><b>U:</b> ${esc(x.user_excerpt||'')}</div>${x.reply_excerpt?`<div style="color:#93c5fd;margin-top:2px;"><b>A:</b> ${esc(x.reply_excerpt)}</div>`:''}</td>
      </tr>`;
    }).join('');
  }catch(e){ document.getElementById('syncBadge').textContent = '通信待機中'; }
}
async function saveExpTag(){ const tag = document.getElementById('expTagIn').value.trim(); await fetch('/api/dev/tag',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({exp_tag:tag})}); fetchTelemetry(true); }
async function setMitsumeEar(enabled){ await fetch('/api/mitsume/toggle',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled})}); fetchTelemetry(true); }
async function setAppendOnly(enabled){ await fetch('/api/daytime_append/toggle',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled})}); fetchTelemetry(true); }
async function setEphemeralSticky(enabled){ await fetch('/api/ephemeral_sticky/toggle',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({enabled})}); fetchTelemetry(true); }
async function clearGearLog(){ if(!confirm('gear_log.jsonl の記録をリセットしますか？')) return; await fetch('/api/dev/clear_log',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'}); fetchTelemetry(true); }
setInterval(()=>fetchTelemetry(false), 2000);
fetchTelemetry(true);
</script>
</body>
</html>"""


def _append_gear_log(record: dict):
    try:
        _GEAR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with _GEAR_LOG_PATH.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:
        pass


def _saccade_covers_question(question_text, saccade):
    """
    Ver.8.8 疑問自動消化の原文照合ガード（誠実『未記載だよ』返答での誤消化を物理遮断）:
    疑問文固有の実質語（資料タイトル共通主題語を除く）またはその技術同義語が、
    サッカード取得済み原文チャンク（left/left2/right）自体に実在するかCPUで検証する。
    """
    if not isinstance(saccade, dict) or not saccade.get("left"):
        return False
    title_subjects = _get_doc_title_subject_words()
    q_sub = {w for w in extract_substantive_words(question_text) if w.lower() not in title_subjects}
    if not q_sub:
        q_sub = extract_substantive_words(question_text)
    if not q_sub:
        return False

    syn_terms, _ = expand_tech_synonyms(question_text)
    q_syn = {w for w in extract_substantive_words(" ".join(syn_terms)) if w.lower() not in title_subjects} if syn_terms else set()

    src_parts = []
    for k in ("left", "left2", "right"):
        ch = saccade.get(k)
        if isinstance(ch, dict):
            src_parts.append(f"{ch.get('heading', '')} {ch.get('text', '')}")
    src_sub = extract_substantive_words(" ".join(src_parts))
    if not src_sub:
        return False

    direct_cov = find_covered_query_terms(q_sub, src_sub)
    if direct_cov:
        return True
    syn_cov = find_covered_query_terms(q_syn, src_sub) if q_syn else set()
    return len(syn_cov) >= 2


def handle_chat(user_text, gear_override="auto", image_base64=""):
    """
    Ver.10.3 並行更新ロスト防止・推論外コミット型トランザクション:
      1) _SESSION_TX_LOCK で会話トランザクションのみ直列化（do_GET や /dev 監視は一切ブロックしない）
      2) STATE_LOCK(1ms) で work 複製と base_snapshot / base_rev を取得
      3) 推論と事後計算はすべて work 上でロック外実行（失敗時は STATE もディスクも1バイトも汚れない）
      4) 成功時のみ STATE_LOCK 内で3-wayマージコミット（推論中の裏レーン調査やUI操作を失わない）
    """
    with _SESSION_TX_LOCK:
        with STATE_LOCK:
            base_rev = _STATE_REV
            base_epoch = _SESSION_EPOCH
            base_snapshot = json.loads(json.dumps(STATE, ensure_ascii=False))
            work = json.loads(json.dumps(base_snapshot, ensure_ascii=False))
        res_payload, gear_log_rec = _execute_chat_on_work(
            work, user_text, gear_override=gear_override, image_base64=image_base64
        )
        with STATE_LOCK:
            if _commit_work_state_safe(STATE, work, base_snapshot=base_snapshot, base_rev=base_rev, base_epoch=base_epoch):
                save_state(STATE)
            res_payload["state"] = get_ui_state_payload(STATE)
        _append_gear_log(gear_log_rec)
        return res_payload


def _execute_chat_on_work(work, user_text, gear_override="auto", image_base64=""):
    import time as _gtime
    _gear_t0 = _gtime.perf_counter()
    _raw_user_text = user_text
    user_text, _forced_gear, _gear_manual = _parse_gear_request(user_text, gear_override)
    _display_user_text = user_text
    _ear_converted = False
    _ear_ms = 0.0
    _ear_note = "素通し"
    if bool(work.get("mitsume_ear_enabled", True)) and MITSUME_EAR.available:
        _ear_ctx = " ".join(str(h.get("display", h.get("content", ""))) for h in (work.get("history") or [])[-4:])[-120:]
        _ic_ear = get_identity_cfg(work)
        _ear_out, _ear_ms, _ear_converted = MITSUME_EAR.maybe_convert_user_input(
            user_text,
            context=_ear_ctx,
            protected_terms=[_ic_ear.get("ai_name", ""), _ic_ear.get("user_call", "")],
        )
        if _ear_converted and _ear_out.strip():
            _ear_note = f"耳変換({_ear_ms:.1f}ms): {user_text[:16]}→{_ear_out[:16]}"
            user_text = _ear_out

    _cur_mode = _classify_turn_mode(user_text)
    _gear_num, _gear_reason, _gear_manual = _select_thought_gear(user_text, _cur_mode, _forced_gear, _gear_manual)

    work["turn_counter"] = int(work.get("turn_counter", 0) or 0) + 1
    work.setdefault("ans", {"fatigue": 0.05})

    saccade = {"summary": "Gear1即応のため資料検索スキップ", "prompt_block": ""} if _gear_num == 1 else run_pre_saccade(work, user_text)
    if saccade.get("left"):
        ev_items = [f"[{saccade['left']['heading']}] {saccade['left']['text'][:160]}"]
        if saccade.get("left2"):
            ev_items.append(f"[{saccade['left2']['heading']}] {saccade['left2']['text'][:160]}")
        if saccade.get("right"):
            ev_items.append(f"[{saccade['right']['heading']}] {saccade['right']['text'][:160]}")
        for ev in ev_items:
            if ev not in work["session_evidence"]:
                work["session_evidence"].append(ev)
        work["session_evidence"] = work["session_evidence"][-24:]

    related_q = None if _gear_num == 1 else find_related_question(work, user_text)
    _cur_has_sac = bool(saccade.get("left"))

    _bypass_sys_msg = ""
    _bypass_hit = ring0.check_exception_bypass(user_text)
    if _bypass_hit:
        _now_bp = datetime.now().isoformat(timespec="seconds")
        _bp_text = f"{_bypass_hit['claim']}（条件: {_bypass_hit['condition']}）"
        _existing_bp = {p.get("text") for p in work.get("pending_memories", [])}
        if _bp_text not in _existing_bp:
            _bp_item = ring0.ensure_common_fields({
                "id": f"pend_bp_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}",
                "text": _bp_text,
                "claim": _bypass_hit["claim"],
                "condition": _bypass_hit["condition"],
                "raw_source_text": user_text[:300],
                "is_speculation": False,
                "source_session": _now_bp[:10],
                "created_at": _now_bp,
                "domain": "memory" if _bypass_hit["scope"] == "user" else "knowledge",
                "source": "ユーザー明示指定",
                "verified": "quarantined",
                "scope": _bypass_hit["scope"],
                "topic_key": _bypass_hit["topic_key"],
                "status": "quarantined",
                "source_ref": f"user_utterance:T{work['turn_counter']}",
                "recall_hits": 1,
                "quarantine_tag": f"exception_bypass:{_bypass_hit['matched_phrase']}",
            }, default_status="quarantined", default_source_ref=f"user_utterance:T{work['turn_counter']}", default_scope=_bypass_hit["scope"])
            _bp_item.update(_inspect_pending_conditions(_bp_item, state=work))
            work.setdefault("pending_memories", []).append(_bp_item)
            _cap_pending_memories(work, max_items=12)
            _bypass_sys_msg = f"📌 例外バイパス検知（{_bypass_hit['matched_phrase']}）→ 裏バッファ（海馬仮置き）へ一時保持しました（睡眠時に自動選別）"

    _min_b1 = ring0.evaluate_unified_b1_pre(work, user_text, cur_mode=_cur_mode, turn_no=work["turn_counter"])
    _ask_loop = ring0.detect_ask_loop_attractor(user_text, recent_history=work.get("history"), had_saccade=_cur_has_sac)
    _gov_rep = ring0.step_physical_governor(work, gear_num=_gear_num, b1_report=_min_b1, ask_loop_report=_ask_loop)

    _frozen_l01 = work.get("session_prefix_l0_l1")
    _just_froze_l01 = False
    if not isinstance(_frozen_l01, list) or not _frozen_l01:
        _l1_seated, _l1_staging, _total_unplaced = build_session_l1_sections(work, max_seated=6, max_staging=3)
        _frozen_l01 = ring0.build_genesis_l0_messages(
            work,
            l1_memory_lines=_l1_seated,
            include_mood_seed=True,
            l1_staging_lines=_l1_staging,
            grey_layer_count=0,
        )
        work["session_prefix_l0_l1"] = _frozen_l01
        work["last_grey_count"] = _total_unplaced
        work["last_staging_sig"] = ring0.compute_staging_sig(work.get("pending_memories"))
        work["staging_sync_event"] = ""
        _just_froze_l01 = True

    _cur_grey_n = _count_unplaced_pending(work)
    _cur_stg_sig = ring0.compute_staging_sig(work.get("pending_memories"))
    _prev_stg_sig = str(work.get("last_staging_sig", "") or "")
    _sync_ev_note = str(work.get("staging_sync_event", "") or "").strip()
    _grey_edge_block = ""
    # Ver.10.9e: 仮置きは裏バッファ運用へ移行したため会話エッジ同期スタンプを停止
    _grey_edge_block = ""
    work["last_grey_count"] = _cur_grey_n
    work["last_staging_sig"] = _cur_stg_sig
    work["staging_sync_event"] = ""

    _est_extra = len(user_text) + len(saccade.get("prompt_block", ""))
    _pf = _maybe_fold_photon_chunks(work, _cur_mode, _est_extra)
    # Ver.10.3 Hole#11対策: 折畳みが発火したターンに既読圧縮されていた場合、履歴から原文が消えるため即座に全文を再取得する
    if _pf and _gear_num != 1 and saccade.get("seen_ptr_hits"):
        saccade = run_pre_saccade(work, user_text)

    # Ver.10.9: 同一KV接頭辞上でLLM自己選択（基準=C / 探求=B / 発想=A）を行い、揮発レンズを送信先頭のみ注入
    _aff_pre = ring0.ensure_affection_state(work)
    _prev_stance_mode = _aff_pre.get("mode", "base")
    _manual_override = bool(_aff_pre.pop("manual_override_once", False))
    _ephemeral_sticky_pre = bool(work.get("ephemeral_sticky_notes", False))
    _append_only_pre = bool(work.get("daytime_append_only", True))
    _fc_pre = work.get("photon_folded_chunks") or []
    _fi_pre = int(work.get("photon_fold_idx", 0) or 0) if _fc_pre else 0
    _fm_pre = _build_photon_chunk_messages(_fc_pre) if _fc_pre else []
    _hist_msgs_pre = []
    for _h0 in work["history"][_fi_pre:]:
        if _h0.get("role") == "user" and _ephemeral_sticky_pre:
            _hc0 = _h0.get("persistent_content", _h0.get("display", _h0["content"]))
        elif _append_only_pre:
            _hc0 = _h0.get("content", _h0.get("display", ""))
        else:
            _hc0 = _h0.get("display", _h0["content"])
        _hist_msgs_pre.append({"role": _h0["role"], "content": _hc0})
    _prefix_msgs_pre = list(_frozen_l01) + _fm_pre + _hist_msgs_pre

    _auto_stance_on = (
        (not _manual_override)
        and (not bool(str(image_base64 or "").strip()))
        and (_gear_num != 1)
        and (ENGINE_BACKEND in ("llama_cpp", "yasakani"))
        and (os.environ.get("ENGINE_AUTO_STANCE", "1").strip() != "0")
        and bool(str(user_text or "").strip())
    )
    _stance_switched = _manual_override
    if _auto_stance_on:
        try:
            _pick_q = (user_text or "").strip()
            _pick_msgs = _prefix_msgs_pre + [{"role": "user", "content": f"{_pick_q}\n\n{ring0.SELF_PICK_TAIL}"}]
            _raw_pick, _ = call_llm(
                _pick_msgs,
                {"temperature": 0.0, "top_p": 1.0, "max_tokens": 4},
                use_slot=True,
                mode="normal",
                solo=False,
                gear_num=1,
                use_breaker=False,
                grammar=ring0.SELF_PICK_GRAMMAR,
            )
            _picked_mode = {"基準": "base", "探求": "explore", "発想": "ideate"}.get(str(_raw_pick or "").strip(), "")
            if _picked_mode:
                _stance_switched = (_picked_mode != _prev_stance_mode)
                ring0.set_affection_mode(work, mode=_picked_mode)
        except Exception as _pick_err:
            print(f"[AUTO-STANCE] skip: {_pick_err}", flush=True)

    _mood_rt = ring0.resolve_style_breath_and_edge(
        work,
        turn_mode=_cur_mode,
        ear_converted=_ear_converted,
        user_text=user_text,
        turn_no=work["turn_counter"],
        advance_edge=True,
    )
    _ephemeral_lens_block = ring0.build_ephemeral_lens_block(
        work,
        mode=ring0.ensure_affection_state(work).get("mode", "base"),
        switched=_stance_switched,
    )
    samp = calc_sampling(work["ans"], work, "normal")

    _active_conflict, _conflict_followup = (None, False)
    _conflict_block = ""
    _conflict_sync_block = str(work.pop("pending_conflict_sync", "") or "").strip()
    if _gear_num == 1:
        _recalled_ltms, _record_ltms = [], []
    else:
        _recalled_ltms, _record_ltms = find_relevant_ltms(
            work,
            user_text,
            had_saccade=_cur_has_sac,
            exclude_ids=work.get("session_l1_ids") or [],
            limit_mem=None,
            limit_rec=3,
        )
        _active_conflict, _conflict_followup = find_active_protected_conflict(work, user_text)
        if _active_conflict:
            _conflict_block = ring0.format_memory_conflict_line(_active_conflict)

    _prev_bm = work.pop("pending_bookmark", None)
    _cur_sac_ids = {
        (saccade.get(k) or {}).get("id")
        for k in ("left", "left2", "right")
        if isinstance(saccade.get(k), dict) and (saccade.get(k) or {}).get("id")
    }
    _bookmark_block = ""
    if isinstance(_prev_bm, dict) and _gear_num != 1 and _prev_bm.get("id") not in _cur_sac_ids:
        _bookmark_block = ring0.format_blink_bookmark_line(_prev_bm)

    _sac_prompt_block = saccade.get("prompt_block", "")
    _unified_timeline_block, _folded_dup_n = tstore.build_unified_memory_view(_recalled_ltms, _sac_prompt_block)
    _recalled_ltms_view = [] if _unified_timeline_block else _recalled_ltms
    _sac_prompt_block_view = "" if _unified_timeline_block else _sac_prompt_block

    # Ver.10.8: 事前の語彙当てゲートを廃止（資料参照ターンのみPass1直後に喉元1ビットシャッターを判定）
    _gap_mirror_block = ""

    _, _persistent_intero, _ephemeral_intero = build_intero_layered(
        work,
        _sac_prompt_block_view,
        related_q=related_q,
        record_ltms=_record_ltms,
        gear_num=_gear_num,
        mood_stamp_block="",  # Ver.10.9: 揮発レンズ(_ephemeral_lens_block)へ一本化
        grey_edge_block=_grey_edge_block,
        bookmark_block=_bookmark_block,
        recalled_ltms=_recalled_ltms_view,
        conflict_block=_conflict_block,
        conflict_sync_block=_conflict_sync_block,
        unified_timeline_block=_unified_timeline_block,
        gap_mirror_block=_gap_mirror_block,
    )
    _has_image = bool(str(image_base64 or "").strip())
    _append_only = bool(work.get("daytime_append_only", True))
    _ephemeral_sticky = bool(work.get("ephemeral_sticky_notes", False))
    _base_u_text = (user_text or "この画像を確認して。")
    _persistent_user_body = _base_u_text + _persistent_intero
    _ephemeral_lead = _ephemeral_intero.lstrip("\n")
    _live_user_content = f"{_ephemeral_lead}\n\n{_persistent_user_body}" if _ephemeral_lead else _persistent_user_body
    _valve_text, _valve_delivery, _valve_requested, _sn_fired_cliff = build_ephemeral_valve(work, gear_num=_gear_num, has_gap_mirror=bool(_gap_mirror_block))
    # Ver.10.7b: [視界の空白] と [今の質感:] を発話末尾へ隣接配置し、発火ターンのみ履歴から蒸発（平常時はKV完全一致）
    _tail_blocks = [b for b in (_gap_mirror_block, _valve_text) if b]
    _base_turn_body = _live_user_content + ("\n\n" + "\n\n".join(_tail_blocks) if _tail_blocks else "")
    # Ver.10.9: 揮発レンズ(C/B/A)は推論送信の先頭のみに差し込み、履歴保存(_persist_user_body)からは完全に蒸発させる
    _turn_text_body = f"{_ephemeral_lens_block}\n\n{_base_turn_body}" if _ephemeral_lens_block else _base_turn_body
    _persist_user_body = _live_user_content

    u_entry = {
        "role": "user",
        "content": ((user_text or "（画像提示）") if _has_image else _persist_user_body),
        "persistent_content": ((user_text or "（画像提示）") if _has_image else _persistent_user_body),
        "display": (f"[📷画像] {_display_user_text}" if _has_image else _display_user_text),
        "time": datetime.now().strftime("%H:%M:%S"),
        "had_saccade": (False if _has_image else _cur_has_sac),
        "was_saccade": _cur_has_sac,
        "turn_mode": _cur_mode,
    }

    _tn = len(work.get("history") or []) // 2
    _fc = work.get("photon_folded_chunks") or []
    _fi = int(work.get("photon_fold_idx", 0) or 0) if _fc else 0
    _fm = _build_photon_chunk_messages(_fc) if _fc else []
    _hist_msgs = []
    for h in work["history"][_fi:]:
        if h.get("role") == "user" and _ephemeral_sticky:
            _hc = h.get("persistent_content", h.get("display", h["content"]))
        elif _append_only:
            _hc = h.get("content", h.get("display", ""))
        else:
            _hc = h.get("display", h["content"])
        _hist_msgs.append({"role": h["role"], "content": _hc})
    _prefix_msgs = list(_frozen_l01) + _fm + _hist_msgs

    if _has_image:
        _raw_b64 = str(image_base64).strip()
        _img_url = _raw_b64 if _raw_b64.startswith("data:") else f"data:image/png;base64,{_raw_b64}"
        _turn_payload = [
            {"type": "image_url", "image_url": {"url": _img_url}},
            {"type": "text", "text": _turn_text_body},
        ]
    else:
        _turn_payload = _turn_text_body
    msgs = _prefix_msgs + [{"role": "user", "content": _turn_payload}]

    reply, tm = call_llm(msgs, samp, use_slot=True, mode="normal", solo=_has_image, gear_num=_gear_num)

    # Ver.10.8: 可視空間バケツ1本化 ＋ 資料参照ターン限定・喉元1ビットシャッター（ピンクの象ゼロ）
    had_saccade = bool(saccade.get("left"))
    en_mode = bool(saccade.get("english_source_mode", False))
    allowed_parts = []
    if had_saccade:
        _l1_vis_bkt = [m.get("content", "") for m in (_frozen_l01[2:] if isinstance(_frozen_l01, list) else [])]
        _rel_q_bkt = [related_q["text"]] if (isinstance(related_q, dict) and related_q.get("text")) else []
        allowed_parts = [
            user_text,
            saccade["left"].get("text", ""),
            saccade["left"].get("heading", ""),
            saccade["left2"].get("text", "") if saccade.get("left2") else "",
            saccade["left2"].get("heading", "") if saccade.get("left2") else "",
            " ".join(f"{ex.get('heading', '')} {ex.get('text', '')}" for ex in (saccade.get("extra_lefts") or [])),
            saccade["right"].get("text", "") if saccade.get("right") else "",
            saccade["right"].get("heading", "") if saccade.get("right") else "",
            " ".join(work.get("pinned_anchors", [])),
            " ".join((h.get("display") or h.get("content", "")) for h in (work.get("history") or [])[-6:]),
            " ".join(get_long_term_memory_texts(limit=12)),
            " ".join(_recalled_ltms or []),
            " ".join(_record_ltms or []),
            " ".join(_l1_vis_bkt),
            " ".join(work.get("questions", [])[-5:]),
            " ".join(_rel_q_bkt),
        ]
        if (not _has_image) and _gear_num != 1:
            _ic_th = get_identity_cfg(work)
            _throat_hits = ring0.find_throat_ungrounded_claims(
                reply,
                "\n".join(allowed_parts),
                ignore_names=(_ic_th.get("ai_name", ""), _ic_th.get("user_call", ""), _ic_th.get("ai_first_person", "")),
            )
            if _throat_hits:
                # Ver.10.8c: Pass1下書きと嘘単語は破棄し、青の口閉じ単独＋物理冷却で1回だけ言い直す（7B用PURE_GAPは減算撤去）
                _p2_valve = ring0.build_ring3_valve_block(["ぴしっと青く口が閉じる"], gear_num=_gear_num)
                _p2_body = f"{_live_user_content}\n\n{_p2_valve}"
                _p2_samp = dict(samp) if isinstance(samp, dict) else samp
                if isinstance(_p2_samp, dict):
                    if "temperature" in _p2_samp:
                        _p2_samp["temperature"] = min(float(_p2_samp["temperature"]), 0.15)
                    if "top_p" in _p2_samp:
                        _p2_samp["top_p"] = min(float(_p2_samp["top_p"]), 0.80)
                reply, tm = call_llm(
                    _prefix_msgs + [{"role": "user", "content": _p2_body}],
                    _p2_samp,
                    use_slot=True,
                    mode="normal",
                    solo=False,
                    gear_num=_gear_num,
                )
                _valve_delivery = "texture_cue"
                _valve_requested = "ぴしっと青く口が閉じる"
                if isinstance(tm, dict):
                    tm["throat_shutter"] = True
                    tm["throat_hits"] = _throat_hits[:3]

    # Ver.10.3: 今回初めて全文投入された資料チャンクIDを既読ポインタへ記録（履歴ターン番号 _tn + 1）
    if _append_only and (not _ephemeral_sticky) and (not _has_image) and saccade.get("left"):
        _sct_cur = work.setdefault("seen_chunk_turns", {})
        _hist_turn_no = _tn + 1
        _cand_chs = [saccade.get("left"), saccade.get("left2"), saccade.get("right")] + list(saccade.get("extra_lefts") or [])
        for _ch in _cand_chs:
            if isinstance(_ch, dict) and _ch.get("id") and _ch["id"] not in _sct_cur:
                _sct_cur[_ch["id"]] = {"turn": _hist_turn_no, "heading": str(_ch.get("heading", ""))[:40]}

    _pr = _update_photon_recall_hits(work, user_text, reply, turn_no=_tn + 1)
    if isinstance(tm, dict):
        if _pr:
            tm["photon_recall"] = _pr
        _pt_now = tm.get("prompt_tokens")
        if _pt_now is None and isinstance(tm.get("cache_n"), int) and isinstance(tm.get("prompt_n"), int):
            _pt_now = tm["cache_n"] + tm["prompt_n"]
        if isinstance(_pt_now, int):
            work["last_prompt_tokens"] = _pt_now
        if _pf:
            tm["photon_fold"] = _pf

    # Ver.10.9c 案A: 物理KV占有率ベースの疲労度（実コンテキスト負荷＋折畳み蓄積に連動）
    _fat_ctx_cap = max(2048, int(os.environ.get("ENGINE_FATIGUE_CTX", "10000") or 10000))
    _cur_fat = float(work["ans"].get("fatigue", 0.05) or 0.05)
    _pt_used = int(work.get("last_prompt_tokens", 0) or 0)
    _folded_n = len(work.get("photon_folded_chunks") or [])
    if _pt_used > 0:
        _kv_ratio = _pt_used / float(_fat_ctx_cap)
        _fold_wear = min(0.30, _folded_n * 0.08)
        _target_fat = 0.05 + _kv_ratio * 0.95 + _fold_wear
        work["ans"]["fatigue"] = round(clamp(max(_cur_fat, _target_fat), 0.05, 1.0), 4)
    else:
        work["ans"]["fatigue"] = round(clamp(_cur_fat + 0.008 + min(0.012, len(reply) / 20000.0), 0.05, 1.0), 4)

    all_docs_lower = ""
    if had_saccade:
        reply_for_drift, _ = strip_resolved_question_tags(reply)
        drift_terms = detect_drift_terms(reply_for_drift, "\n".join(allowed_parts), english_source_mode=en_mode)
        mode_tag = "（英語資料モード）" if en_mode else ""
        drift_summary = (
            f"未照合の飛び出し候補{mode_tag}: {', '.join(drift_terms)}"
            if drift_terms
            else f"未照合の飛び出しなし{mode_tag}"
        )
        if drift_terms:
            thorn = f"未照合語({', '.join(drift_terms[:3])}) ← 発話: {user_text[:45]}"
            if thorn not in work["unresolved_thorns"]:
                work["unresolved_thorns"].append(thorn)
                work["unresolved_thorns"] = work["unresolved_thorns"][-10:]
            store = load_doc_store()
            all_docs_lower = norm_nfkc(" ".join(c.get("text", "") for c in store.get("chunks", []))).lower()
    else:
        drift_terms = []
        drift_summary = "資料未参照のため静音待機"

    reply_no_qtag, claimed_q_nums = strip_resolved_question_tags(reply)
    drift_before = float((work.get("pivots") or {}).get("drift", DRIFT_HOME) or 0.0)
    drift_note = update_dynamic_drift(work, reply_no_qtag, drift_terms, had_saccade, all_docs_lower=all_docs_lower)
    drift_after = float((work.get("pivots") or {}).get("drift", DRIFT_HOME) or 0.0)
    drift_increased = drift_after > drift_before + 1e-6

    prev_ai_txt = ""
    for _ph in reversed(work.get("history") or []):
        if _ph.get("role") == "assistant":
            prev_ai_txt = str(_ph.get("display", _ph.get("content", ""))).strip()
            break
    _l0_a0_txt = str(_frozen_l01[1].get("content", "")) if (isinstance(_frozen_l01, list) and len(_frozen_l01) >= 2 and isinstance(_frozen_l01[1], dict)) else ""
    _b1_pr = ring0.evaluate_unified_b1_post(work, reply_no_qtag, prev_ai_text=prev_ai_txt, had_saccade=had_saccade, drift_terms=drift_terms, l0_text=_l0_a0_txt)
    ns = calc_sampling(work["ans"], work, "normal")

    # 持ち帰り疑問の自動消化（口語否定ガード＋サッカード原文語照合）
    question_note = "待機中"
    resolved_sys_msg = ""
    if related_q:
        target_q_num = related_q["q_num"]
        _is_hl_q = ring0.is_half_lung_question(related_q["text"])
        user_confirmed = (
            ring0.is_half_lung_resolved_by_user(user_text)
            if _is_hl_q
            else bool(USER_RESOLVED_CONFIRM_RE.search(user_text))
        )
        ai_claimed = target_q_num in claimed_q_nums
        src_covers_q = _saccade_covers_question(related_q["text"], saccade) if had_saccade else False
        cpu_evidence_resolved = bool(
            had_saccade
            and src_covers_q
            and (not drift_increased)
            and (not RESEARCH_REFUSAL_RE.search(reply_no_qtag))
            and len(reply_no_qtag.strip()) >= 24
        )
        if ai_claimed or user_confirmed or cpu_evidence_resolved:
            if (not drift_increased) and (user_confirmed or (had_saccade and src_covers_q)):
                q_idx = related_q["index"]
                if 0 <= q_idx < len(work.get("questions", [])) and work["questions"][q_idx] == related_q["text"]:
                    resolved_q_txt = work["questions"].pop(q_idx)
                    now_iso = datetime.now().isoformat(timespec="seconds")
                    work["resolved_questions"].append({"text": resolved_q_txt, "resolved_at": now_iso})
                    work["resolved_questions"] = work["resolved_questions"][-30:]

                    if _is_hl_q:
                        _hl_topic = ring0.strip_half_lung_boilerplate(resolved_q_txt)[:36]
                        _hl_out = re.sub(r"\s+", " ", str(user_text or "")).strip()[:80]
                        cpu_mem_text = f"【片肺確定】{_hl_topic} → {_hl_out} ← 対話結果"
                    else:
                        cpu_mem_text = build_cpu_resolved_memory_text(resolved_q_txt, user_text, saccade)
                    _q_parts = cpu_mem_text.split(" ← ", 1)
                    _q_claim = _q_parts[0].strip()
                    _q_cond = _q_parts[1].strip() if len(_q_parts) > 1 else "対話および参照資料で確認"
                    _q_raw = (saccade["left"]["text"][:360] if saccade.get("left") else user_text[:300])
                    _q_sref = f"doc_chunk:{saccade['left']['id']}" if saccade.get("left") else f"user_utterance:T{work['turn_counter']}"
                    _q_full_txt = f"{_q_claim}（条件: {_q_cond}）"
                    existing_all = {e["text"] for e in load_long_term_memory()} | {p["text"] for p in work.get("pending_memories", [])}
                    if cpu_mem_text not in existing_all and _q_full_txt not in existing_all:
                        _q_item = ring0.ensure_common_fields({
                            "id": f"pend_q_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}",
                            "text": _q_full_txt,
                            "claim": _q_claim,
                            "condition": _q_cond,
                            "raw_source_text": _q_raw,
                            "is_speculation": False,
                            "source_session": now_iso[:10],
                            "created_at": now_iso,
                            "domain": ("memory" if _is_hl_q else ("record" if saccade.get("left") else "knowledge")),
                            "source": ("片肺メモ確定" if _is_hl_q else (saccade["left"].get("doc_title", "参照資料")[:36] if saccade.get("left") else "対話確認")),
                            "verified": "resolved",
                            "scope": ("user" if _is_hl_q else "base"),
                            "status": "quarantined",
                            "source_ref": _q_sref,
                        }, default_status="quarantined", default_source_ref=_q_sref, default_scope=("user" if _is_hl_q else "base"))
                        _q_item.update(_inspect_pending_conditions(_q_item, state=work))
                        if not (_q_item.get("compression_meta") or {}).get("weasel_words"):
                            _q_item["cond_status"] = "ok"
                            _q_item["cond_note"] = "CPU決定論構築OK（自己汚染ゼロ）"
                        work["pending_memories"].append(_q_item)
                        _cap_pending_memories(work, max_items=12)
                    question_note = f"Q{target_q_num} 片肺→確定(仮記憶へ・KV維持)" if _is_hl_q else f"Q{target_q_num} 自動消化→仮記憶へ（KV維持）"
                    resolved_sys_msg = (
                        f"💡 持ち帰り疑問を自動消化しました（KV維持のためプレフィックス反映は睡眠時に実施）\n"
                        f"・解消した疑問: {resolved_q_txt}\n"
                        f"・仮記憶候補へ追加: {cpu_mem_text}"
                    )
            else:
                reason_blk = "未照合飛出上昇" if drift_increased else "原文裏付け不足"
                question_note = f"Q{target_q_num} 解消保留（{reason_blk}ガード）"
        else:
            question_note = f"関連疑問 Q{target_q_num} を参照中（継続）"

    # Ver.10.7: 片肺メモ（未完了の予定・検討・迷い）を既存の持ち帰り疑問棚へ静かに預ける（KV無傷）
    if _gear_num != 1 and not resolved_sys_msg:
        _new_hl_q = ring0.extract_half_lung_question(user_text)
        if _new_hl_q:
            _cur_qs = work.setdefault("questions", [])
            _new_hl_sub = {
                w for w in extract_substantive_words(ring0.strip_half_lung_boilerplate(_new_hl_q))
                if len(w) >= 2 and w not in ring0.HALF_LUNG_GENERIC_WORDS
            }
            _hl_dup = False
            for _eq in _cur_qs:
                if _eq == _new_hl_q:
                    _hl_dup = True
                    break
                if ring0.is_half_lung_question(_eq):
                    _eq_sub = {
                        w for w in extract_substantive_words(ring0.strip_half_lung_boilerplate(_eq))
                        if len(w) >= 2 and w not in ring0.HALF_LUNG_GENERIC_WORDS
                    }
                    if _new_hl_sub and _eq_sub and len(find_covered_query_terms(_eq_sub, _new_hl_sub)) >= 1:
                        _hl_dup = True
                        break
            if not _hl_dup:
                _cur_qs.append(_new_hl_q)
                work["questions"] = _cur_qs[-8:]
                if question_note == "待機中":
                    question_note = f"片肺メモ預かり→Q{len(work['questions'])}（KV維持）"

    work["last_saccade"] = {
        "left": saccade.get("left"),
        "left2": saccade.get("left2"),
        "right": saccade.get("right"),
        "right_reason": saccade.get("right_reason", ""),
        "drift_terms": drift_terms,
        "rescued": bool(saccade.get("rescued", False)),
        "fallback_promoted": bool(saccade.get("fallback_promoted", False)),
        "synonym_used": saccade.get("synonym_used", []),
        "english_source_mode": en_mode,
    }

    clean_reply = re.sub(r"<\|im_(?:start|end)\|>.*", "", reply_no_qtag, flags=re.DOTALL).strip()
    _ic_r = get_identity_cfg(work)
    clean_reply = re.sub(r"\s*[（\[](?:基本|ユーザー)(?:/出典:[^）\]]*)?(?:/★疑問解消)?[）\]]", "", clean_reply).strip()
    if _ic_r["ai_first_person"] != "俺" and _ic_r["user_call"]:
        clean_reply = re.sub(r"(頑張った|疲れた|お疲れの)俺([をにの])", lambda m: m.group(1) + _ic_r["user_call"] + m.group(2), clean_reply)
    clean_reply, _leak_flags = ring0.detect_and_trim_internal_leaks(clean_reply)
    if _gov_rep.get("high_fatigue") and clean_reply.endswith(("？", "?")):
        _sh_parts = re.split(r"(?<=[。！!\n])", clean_reply)
        _sh_kept = [s for s in _sh_parts if s.strip() and not s.strip().endswith(("？", "?"))]
        if _sh_kept:
            clean_reply = "".join(_sh_kept).strip()

    # 出力側そろばん（0.1ms 純CPU まばたき検算）
    _abacus_res = ring0.audit_and_fix_abacus_reply(clean_reply)
    clean_reply = _abacus_res["text"]

    work["history"].extend([
        u_entry,
        {
            "role": "assistant",
            "content": (reply if (_append_only and not _leak_flags and not claimed_q_nums and not _abacus_res["fixed"]) else clean_reply),
            "display": clean_reply,
            "time": datetime.now().strftime("%H:%M:%S"),
        },
    ])

    _next_bm = run_post_reply_blink_saccade(work, clean_reply, exclude_ids=_cur_sac_ids)
    work["pending_bookmark"] = _next_bm

    _cliff_scan = ring0.inspect_reply_for_cliffs(
        work,
        clean_reply,
        turn_no=work["turn_counter"],
        ai_name=_ic_r.get("ai_name", ""),
        had_drift_guilt=drift_increased,
        drift_terms=drift_terms,
    )
    _, _sn_now = ring0.ensure_speech_and_self_name_state(work)
    _cn_leaks = ring0.detect_cn_leak(clean_reply, vocab_chars=MITSUME_EAR.vocab_chars)
    _cn_note = f"中国語混入検知({','.join(_cn_leaks[:3])})" if _cn_leaks else "純日本語OK"
    _leak_note = f"内部語漏洩({','.join(_leak_flags[:3])})" if _leak_flags else "漏洩0"

    _kv_ratio = None
    _prompt_tok_val = None
    _comp_tok_val = None
    _tok_per_sec = None
    _infer_sec_val = None
    if isinstance(tm, dict):
        _det = tm.get("prompt_tokens_details") if isinstance(tm.get("prompt_tokens_details"), dict) else {}
        _cached_tok = tm.get("cache_n", _det.get("cached_tokens"))
        _prompt_tok = tm.get("prompt_tokens")
        if _prompt_tok is None and isinstance(_cached_tok, int) and isinstance(tm.get("prompt_n"), int):
            _prompt_tok = _cached_tok + tm["prompt_n"]
        _prompt_tok_val = _prompt_tok if isinstance(_prompt_tok, int) else None
        _ct_raw = tm.get("completion_tokens", tm.get("predicted_n"))
        _comp_tok_val = _ct_raw if isinstance(_ct_raw, int) else None
        if isinstance(_cached_tok, int) and isinstance(_prompt_tok, int) and _prompt_tok > 0:
            _kv_ratio = round(_cached_tok / _prompt_tok, 3)
        _infer_sec_val = tm.get("infer_sec")
        _tps_raw = tm.get("tok_per_sec", tm.get("predicted_per_second"))
        if isinstance(_tps_raw, (int, float)) and _tps_raw > 0:
            _tok_per_sec = round(float(_tps_raw), 1)
        elif isinstance(_comp_tok_val, int) and _comp_tok_val > 0 and isinstance(_infer_sec_val, (int, float)) and _infer_sec_val > 0:
            _tok_per_sec = round(_comp_tok_val / float(_infer_sec_val), 1)
    _seen_ptr_hits = int(saccade.get("seen_ptr_hits", 0) or 0)

    _gear_sec = round(_gtime.perf_counter() - _gear_t0, 2)
    _gear_names = {1: "Gear1: ⚡爆速即応", 2: "Gear2: 🧭標準1パス鏡"}
    _gear_payload = {
        "gear": _gear_num,
        "name": _gear_names[_gear_num],
        "manual": _gear_manual,
        "reason": _gear_reason,
        "sec": _gear_sec,
        "time": datetime.now().strftime("%H:%M:%S"),
        "user_excerpt": user_text[:60],
    }
    work["last_gear"] = _gear_payload
    work["last_meta"] = {
        "temperature": ns["temperature"],
        "top_p": ns["top_p"],
        "max_tokens": ns["max_tokens"],
        "kv_info": _format_engine_kv_info(tm),
        "zero_system_prompt": True,
        "system_prompt_chars": 0,
        "kv_cache_ratio": _kv_ratio,
        "tok_per_sec": _tok_per_sec,
        "prompt_tokens": _prompt_tok_val,
        "completion_tokens": _comp_tok_val,
        "seen_ptr_hits": _seen_ptr_hits,
        "valve_delivery": _valve_delivery,
        "valve_requested": _valve_requested,
        "leak_note": _leak_note,
        "saccade_summary": saccade.get("summary", "資料未検索"),
        "drift_summary": drift_summary,
        "drift_note": drift_note,
        "question_note": question_note,
        "gov_summary": _gov_rep["summary"],
        "b1_summary": _b1_pr["summary"],
        "cn_note": _cn_note,
        "ear_note": _ear_note,
        "ear_ms": _ear_ms,
        "ear_converted": _ear_converted,
        "self_name_note": _sn_now.get("last_note", "平常(透過モード)"),
        "mood_expr": _mood_rt["expr"],
        "mood_breath": _mood_rt["breath"],
        "mood_stamped": _mood_rt["stamped"],
        "staging_sync_line": _grey_edge_block,
        "blink_bookmark": (_next_bm.get("heading", "") if isinstance(_next_bm, dict) else ""),
        "blink_consumed": bool(_bookmark_block),
        "love_form": ring0.ensure_affection_state(work)["love_form"],
        "floor": ring0.ensure_affection_state(work)["floor"],
        "ask_loop_triggered": bool(_ask_loop.get("triggered")),
        "recalled_ltm_count": len(_recalled_ltms),
        "abacus_note": _abacus_res["note"],
        "folded_dup_ltm": _folded_dup_n,
        "unified_timeline": bool(_unified_timeline_block),
        "gap_mirror": _gap_mirror_block,
        "gear_summary": f"{_gear_names[_gear_num]} ({_gear_sec}s)",
    }

    gear_log_rec = {
        "ts": datetime.now().isoformat(timespec="seconds"),
        "gear": _gear_num,
        "manual": _gear_manual,
        "reason": _gear_reason,
        "turn_mode": _cur_mode,
        "sec": _gear_sec,
        "lane": "chat",
        "sanctuary_active": SANCTUARY_ACTIVE,
        "gov_events": _gov_rep["events"],
        "zero_system_prompt": True,
        "system_prompt_chars": 0,
        "drift_after": drift_after,
        "drift_count": len(drift_terms),
        "valve_requested": _valve_requested,
        "valve_delivery": _valve_delivery,
        "kv_cache_ratio": _kv_ratio,
        "tok_per_sec": _tok_per_sec,
        "infer_sec": _infer_sec_val,
        "prompt_tokens": _prompt_tok_val,
        "completion_tokens": _comp_tok_val,
        "seen_ptr_hits": _seen_ptr_hits,
        "leak_flags": _leak_flags,
        "love_form": ring0.ensure_affection_state(work)["love_form"],
        "floor": ring0.ensure_affection_state(work)["floor"],
        "affection_mode": ring0.ensure_affection_state(work)["mode"],
        "ask_loop_triggered": bool(_ask_loop.get("triggered")),
        "mood_expr": ("⚡" + _mood_rt["expr"] if _mood_rt["stamped"] else _mood_rt["expr"]),
        "mood_breath": _mood_rt["breath"],
        "mood_stamped": _mood_rt["stamped"],
        "self_name_fired_cliff": _sn_fired_cliff,
        "next_cliff_armed": _cliff_scan.get("cliff", ""),
        "cn_leaks": _cn_leaks,
        "cn_leak_count": len(_cn_leaks),
        "ear_converted": _ear_converted,
        "ear_ms": _ear_ms,
        "staging_synced": bool(_grey_edge_block),
        "blink_armed": bool(_next_bm),
        "blink_consumed": bool(_bookmark_block),
        "ephemeral_sticky": _ephemeral_sticky,
        "recalled_ltm_count": len(_recalled_ltms),
        "folded_dup_ltm": _folded_dup_n,
        "unified_timeline": bool(_unified_timeline_block),
        "gap_mirror": bool(_gap_mirror_block),
        "abacus_fixed": bool(_abacus_res["fixed"]),
        "abacus_note": _abacus_res["note"],
        "exp_tag": str(work.get("dev_exp_tag", "") or ""),
        "user_excerpt": _raw_user_text[:50],
        "reply_excerpt": clean_reply[:70],
    }
    # Ver.10.9e: 仮置きは裏側自動選別へ移行したためチャット内操作カードを非表示化
    _staging_action = None
    _conflict_action = ring0.detect_memory_conflict_intent(
        _raw_user_text,
        reply_text=clean_reply,
        conflict=_active_conflict,
        was_followup=_conflict_followup,
    )
    work["last_active_conflict"] = (
        {"old_id": _active_conflict["old_id"], "new_id": _active_conflict["new_id"]}
        if _active_conflict else None
    )
    _sys_notes = [x for x in (resolved_sys_msg, _bypass_sys_msg) if x]
    return {
        "reply": clean_reply,
        "resolved_note": "\n".join(_sys_notes),
        "staging_action": _staging_action,
        "conflict_action": _conflict_action,
        "gear": _gear_payload,
        "governor": _gov_rep,
    }, gear_log_rec


def run_overnight_thorn_crosscheck(thorns, resolved_questions=None):
    if not thorns:
        return []
    store = load_doc_store()
    chunks = store.get("chunks", [])
    if not chunks:
        return []

    title_subjects = _get_doc_title_subject_words()
    resolved_non_subj = set()
    for rq in (resolved_questions or [])[-6:]:
        r_txt = rq.get("text", "") if isinstance(rq, dict) else str(rq)
        for w in extract_substantive_words(r_txt):
            if w.lower() not in title_subjects:
                resolved_non_subj.add(w.lower())

    matches = []
    used_chunk_ids = set()
    for thorn in thorns[-2:]:
        m_terms = re.search(r"未照合語\(([^)]+)\)", thorn)
        m_utt = re.search(r"発話:\s*(.+)", thorn)
        q_parts = []
        if m_terms:
            q_parts.append(m_terms.group(1).replace(",", " "))
        if m_utt:
            q_parts.append(m_utt.group(1))
        query = " ".join(q_parts).strip() or thorn

        syn_terms, _ = expand_tech_synonyms(query)
        base_s = compute_bm25_scores(query, chunks, include_title=False)
        syn_s = compute_bm25_scores(" ".join(syn_terms), chunks, include_title=False) if syn_terms else [0.0] * len(chunks)

        scored_items = []
        for i in range(len(chunks)):
            if chunks[i]["id"] in used_chunk_ids:
                continue
            sc_raw = base_s[i] + syn_s[i] * SYNONYM_WEIGHT
            if sc_raw <= 0:
                continue
            if resolved_non_subj:
                c_sub = extract_substantive_words(f"{chunks[i].get('heading', '')} {chunks[i].get('text', '')[:300]}")
                if len(find_covered_query_terms(resolved_non_subj, c_sub)) >= 2:
                    sc_raw *= 0.65
            scored_items.append((round(sc_raw, 3), chunks[i]))
        ranked = sorted(scored_items, key=lambda x: x[0], reverse=True)
        if ranked and ranked[0][0] >= 1.8:
            sc, ch = ranked[0]
            used_chunk_ids.add(ch["id"])
            matches.append({
                "thorn": thorn,
                "heading": ch["heading"],
                "doc_title": ch["doc_title"],
                "score": sc,
                "excerpt": ch["text"][:220],
            })
    return matches


def _strip_slot_tag_prefix(text):
    s = str(text or "").strip()
    s = re.sub(r"^[\-\*・•\d\.\)）\s]+", "", s).strip()
    s = re.sub(r"^(?:\[\s*(?:CLAIM|COND|主張|条件)\s*\]|(?:CLAIM|COND|主張|条件))\s*[:：]?\s*", "", s, flags=re.I).strip()
    return s


def _extract_capped_pending_lines(sl_out, existing_texts, max_items=NREM_MAX_PENDING):
    results = []
    seen = set(existing_texts)
    for ln in (sl_out or "").splitlines():
        raw = ln.strip()
        if not raw or re.match(r"^(?:以下|要約|抽出|記憶|長期記録).{0,25}[:：]$", raw):
            continue
        raw_no_bullet = re.sub(r"^[\-\*・•\d\.\)）\s]+", "", raw).strip()
        # 単体の [COND] / COND: 行は仮記憶本体として採用しない
        if re.match(r"^(?:\[\s*(?:COND|条件)\s*\]|(?:COND|条件)\s*[:：])", raw_no_bullet, flags=re.I):
            continue
        cleaned = _strip_slot_tag_prefix(raw_no_bullet)
        if len(cleaned) < 8 or cleaned in seen:
            continue
        seen.add(cleaned)
        results.append(cleaned)
        if len(results) >= max_items:
            break
    return results


def handle_sleep_dream():
    """Ver.10.3 並行安全・推論外コミット型睡眠：NREM/REM 2コールのみ・感情化石ゼロ・失敗時無傷"""
    with _SESSION_TX_LOCK:
        with STATE_LOCK:
            base_rev = _STATE_REV
            base_epoch = _SESSION_EPOCH
            base_snapshot = json.loads(json.dumps(STATE, ensure_ascii=False))
            work = json.loads(json.dumps(base_snapshot, ensure_ascii=False))
        res_payload, should_purge_temp = _execute_sleep_dream_on_work(work)
        with STATE_LOCK:
            if _commit_work_state_safe(STATE, work, base_snapshot=base_snapshot, base_rev=base_rev, base_epoch=base_epoch):
                save_state(STATE)
                if should_purge_temp:
                    purge_temp_doc_store()
            res_payload["state"] = get_ui_state_payload(STATE)
        return res_payload


def _hippo_norm_text(text):
    s = _strip_slot_tag_prefix(text)
    s = re.sub(r"（条件[:：][^）]*）", "", s)
    s = re.sub(r"\(条件[:：][^)]*\)", "", s)
    s = re.sub(r"[\s。、！？.,!?「」『』（）()\[\]・:：\-―ー]+", "", s)
    return s.lower()


def _hippo_text_match(a, b):
    na = _hippo_norm_text(a)
    nb = _hippo_norm_text(b)
    if len(na) < 5 or len(nb) < 5:
        return False
    if (na in nb or nb in na) and min(len(na), len(nb)) >= 6:
        if (min(len(na), len(nb)) / float(max(len(na), len(nb)))) >= 0.42:
            return True
    ba = {na[i : i + 2] for i in range(len(na) - 1)}
    bb = {nb[i : i + 2] for i in range(len(nb) - 1)}
    if not ba or not bb:
        return False
    jac = len(ba & bb) / float(len(ba | bb))
    return jac >= 0.45


def _consolidate_hippocampus_buffer(work, added_pending, sl_out, now_iso, promote_fn=None):
    """
    Ver.10.9e 海馬裏バッファ自動選別:
      - [CLAIM]/[COND] 生タグのクリーニング
      - 反復出現カウント（別セッション再登場で seen_sessions += 1）
      - REM検算NG（膨らませ注意等）は即時揮発
      - 反復出現(>=2) または 固定した共有メモ(pinned_anchors)一致 は静かに長期記憶へ自動昇格
      - 1回限りの話題・勘違いは2回目の睡眠(TTL=2)で自然揮発
    """
    all_p = [p for p in (work.get("pending_memories") or []) if isinstance(p, dict)]
    added_ptrs = {id(x) for x in (added_pending or [])}
    old_items = [p for p in all_p if id(p) not in added_ptrs]
    new_items = [p for p in all_p if id(p) in added_ptrs]

    for p in all_p:
        if p.get("claim"):
            p["claim"] = _strip_slot_tag_prefix(p["claim"])
        if p.get("text"):
            p["text"] = _strip_slot_tag_prefix(p["text"])

    refreshed_ptrs = set()
    merged = list(old_items)

    # 1) 今回抽出された新候補が既存バッファと一致したら重複追加せず反復カウント+1
    for np in new_items:
        n_key = np.get("claim") or np.get("text") or ""
        matched_old = None
        for op in old_items:
            o_key = op.get("claim") or op.get("text") or ""
            if _hippo_text_match(n_key, o_key):
                matched_old = op
                break
        if matched_old is not None:
            matched_old["seen_sessions"] = int(matched_old.get("seen_sessions", 1) or 1) + 1
            refreshed_ptrs.add(id(matched_old))
            if np.get("dream_audit"):
                matched_old["dream_audit"] = np["dream_audit"]
            if np.get("condition") and not matched_old.get("condition"):
                matched_old["condition"] = np["condition"]
        else:
            np.setdefault("seen_sessions", 1)
            merged.append(np)

    # 2) sl_out 本文側で既存バッファと同一話題が再抽出されていた場合も反復カウント+1
    sl_cands = []
    for ln in (sl_out or "").splitlines():
        raw_nb = re.sub(r"^[\-\*・•\d\.\)）\s]+", "", ln.strip()).strip()
        if not raw_nb or re.match(r"^(?:\[\s*(?:COND|条件)\s*\]|(?:COND|条件)\s*[:：])", raw_nb, flags=re.I):
            continue
        cln = _strip_slot_tag_prefix(raw_nb)
        if len(cln) >= 6:
            sl_cands.append(cln)

    for op in old_items:
        if id(op) in refreshed_ptrs:
            continue
        o_key = op.get("claim") or op.get("text") or ""
        if any(_hippo_text_match(o_key, sc) for sc in sl_cands):
            op["seen_sessions"] = int(op.get("seen_sessions", 1) or 1) + 1
            refreshed_ptrs.add(id(op))

    anchors = [str(a).strip() for a in (work.get("pinned_anchors") or []) if str(a).strip()]

    def _default_promote(item):
        ring0.transition_status(item, "promoted", manual_approved=True, reason="hippocampus_auto_promote")
        append_long_term_memories(
            [item["text"]],
            source_session=item.get("source_session"),
            meta_overrides=item,
        )

    do_promote = promote_fn if callable(promote_fn) else _default_promote

    survivors = []
    promoted_cnt = 0
    evap_rem_cnt = 0
    evap_ttl_cnt = 0

    for p in merged:
        p_key = p.get("claim") or p.get("text") or ""
        if len(_hippo_norm_text(p_key)) < 5:
            evap_ttl_cnt += 1
            continue

        da = p.get("dream_audit") if isinstance(p.get("dream_audit"), dict) else {}
        da_status = str(da.get("status") or "").strip()
        anchor_hit = any(_hippo_text_match(p_key, a) for a in anchors)
        seen_n = int(p.get("seen_sessions", 1) or 1)
        is_fresh = (id(p) in added_ptrs) or (id(p) in refreshed_ptrs)
        age = 1 if is_fresh else (int(p.get("sleep_age", 1) or 1) + 1)

        p["seen_sessions"] = seen_n
        p["sleep_age"] = age
        p["last_hippo_at"] = now_iso

        # A) REM検算NG（膨らませ注意等）はアンカー一致がない限り即時揮発
        if da_status and da_status != "seated_ok" and not anchor_hit:
            evap_rem_cnt += 1
            continue

        # B) 反復出現(2セッション以上) または 共有メモ一致 は長期記憶へ自動昇格
        if (anchor_hit or seen_n >= 2) and (da_status in ("", "seated_ok")):
            try:
                do_promote(p)
                promoted_cnt += 1
                continue
            except Exception:
                pass

        # C) 1回限りの話題・勘違いは2回目の睡眠で自然揮発
        if age >= 2:
            evap_ttl_cnt += 1
            continue

        # D) 次のセッションまで裏バッファで静かに待機
        survivors.append(p)

    work["pending_memories"] = survivors[-6:]
    return {
        "promoted": promoted_cnt,
        "evaporated": evap_rem_cnt + evap_ttl_cnt,
        "evap_rem": evap_rem_cnt,
        "evap_ttl": evap_ttl_cnt,
        "retained": len(work["pending_memories"]),
    }


def _execute_sleep_dream_on_work(work):
    user_utts = [f"- {h.get('display', h['content'])[:200]}" for h in work["history"][-12:] if h.get("role") == "user"]
    anchors = [f"- {a}" for a in work.get("pinned_anchors", [])[-5:]]
    all_evs = work.get("session_evidence", [])
    ev_tail_start = max(0, len(all_evs) - 6)
    evidences = [f"- {e}" for e in all_evs[ev_tail_start:]]

    nrem_material_parts = []
    if user_utts:
        nrem_material_parts.append("【ユーザー発話】\n" + "\n".join(user_utts))
    if anchors:
        nrem_material_parts.append("【生アンカー（共有前提）】\n" + "\n".join(anchors))
    if evidences:
        nrem_material_parts.append("【会話中に参照した資料原文】\n" + "\n".join(evidences))
    glymph_wash = _run_glymphatic_wash(work)
    if glymph_wash["promoted_block"]:
        nrem_material_parts.append("【海馬検疫通過チャンク（優先整理対象）】\n" + glymph_wash["promoted_block"])
    if glymph_wash["retained_block"]:
        nrem_material_parts.append("【海馬保留チャンク（参考）】\n" + glymph_wash["retained_block"])
    nrem_material = "\n\n".join(nrem_material_parts) or "（今日の確認済み材料はありません）"

    sl_out, _ = call_llm(
        [
            {
                "role": "system",
                "content": (
                    "あなたは睡眠（NREM）の記憶整理プロセスです（2スロット減算仕様）。"
                    "引用文や長い説明は書かず、確認できた事実・合意事項だけを最大2件、"
                    "必ず以下の2行ペア形式で出力してください（前置き・JSON禁止）。\n"
                    "CLAIM: 結論1行（50文字前後）\n"
                    "COND: 成立条件・対象・数値前提・限定語1行（省略不可）\n"
                    "未確認の推測をやむを得ず残す場合のみ CLAIM の先頭に「[推測] 」を付けてください。"
                ),
            },
            {
                "role": "user",
                "content": "以下の確認済み材料から、翌朝の仮置きカードへ出す候補を最大2件、CLAIM/CONDの2行形式で抽出してください。\n\n" + nrem_material,
            },
        ],
        calc_sampling(work["ans"], work, "sleep"),
        use_slot=False,
        mode="sleep",
    )

    ltm_entries = load_long_term_memory()
    existing_all = {e["text"] for e in ltm_entries} | {p["text"] for p in work.get("pending_memories", [])}
    parsed_slots = ring0.parse_two_slot_output(sl_out)[:NREM_MAX_PENDING]
    if not parsed_slots:
        for ln in _extract_capped_pending_lines(sl_out, existing_all, max_items=NREM_MAX_PENDING):
            parsed_slots.append({"claim": ln, "condition": ""})

    # Hole 3修正: 末尾スライスでも session_evidence の実インデックスを保持する
    raw_pool = [(f"session_ev:{ev_tail_start + idx_e}", str(ev)) for idx_e, ev in enumerate(all_evs[ev_tail_start:])]
    raw_pool += [
        (f"user_utt:{idx_u}", str(h.get("display", h.get("content", ""))))
        for idx_u, h in enumerate([x for x in work.get("history", [])[-12:] if x.get("role") == "user"])
    ]

    def _pick_raw_source(claim_txt, cond_txt):
        q_terms = set(ring0.normalize_topic_key(f"{claim_txt} {cond_txt}", max_terms=6).split("::")) - {"general", ""}
        best, best_sc = ("direct:nrem", ""), 0
        for sref, rtxt in raw_pool:
            sc = sum(1 for t in q_terms if len(t) >= 2 and t.lower() in rtxt.lower())
            if sc > best_sc:
                best_sc, best = sc, (sref, rtxt[:420])
        return best

    now_iso = datetime.now().isoformat(timespec="seconds")
    today_str = now_iso[:10]
    added_pending = []
    for i, slot in enumerate(parsed_slots):
        cl = _strip_slot_tag_prefix(slot.get("claim", ""))
        cd = _strip_slot_tag_prefix(slot.get("condition", ""))
        if len(cl) < 6:
            continue
        slot["claim"] = cl
        slot["condition"] = cd
        full_txt = f"{cl}（条件: {cd}）" if cd else cl
        if len(cl) < 6 or full_txt in existing_all:
            continue
        existing_all.add(full_txt)
        sref, raw_src = _pick_raw_source(cl, cd)
        item = ring0.ensure_common_fields({
            "id": f"pend_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}_{i}",
            "text": full_txt,
            "claim": cl,
            "condition": cd,
            "raw_source_text": raw_src,
            "is_speculation": cl.startswith("[推測]"),
            "source_session": today_str,
            "created_at": now_iso,
            "status": "quarantined",
            "posture": "floating",
            "weight": "unknown",
            "source_ref": sref,
        }, default_status="quarantined", default_source_ref=sref, default_weight="unknown", default_posture="floating")
        item.update(_attach_quarantine_meta(full_txt, glymph_wash, work))
        item.update(_inspect_pending_conditions(item, state=work))
        work["pending_memories"].append(item)
        added_pending.append(item)
    _cap_pending_memories(work, max_items=12)

    audit_targets = list(added_pending)
    seen_aid = {p.get("id") for p in audit_targets}
    for p in reversed(work.get("pending_memories") or []):
        if len(audit_targets) >= 4:
            break
        if isinstance(p, dict) and p.get("id") not in seen_aid and not p.get("dream_audit"):
            audit_targets.append(p)
            seen_aid.add(p.get("id"))

    thorns = work.get("unresolved_thorns", [])[-4:]
    recent_resolved = work.get("resolved_questions", [])[-6:]
    crosscheck_hits = run_overnight_thorn_crosscheck(thorns, resolved_questions=recent_resolved)

    recent_ltm_texts = [ring0.format_l1_memory_line(e).lstrip("・") for e in ltm_entries[-6:]]
    pending_texts = [
        f"#{idx_p} {p['text']} [原文抜粋: {str(p.get('raw_source_text') or '')[:90]}]"
        for idx_p, p in enumerate(audit_targets, 1)
    ]
    pending_block = ("\n未検算の仮記憶候補（原文照合対象）:\n" + "\n".join(f"- {p}" for p in pending_texts)) if pending_texts else ""
    resolved_block = (
        "\n解消済みの疑問（同じ問いを繰り返さないこと）:\n"
        + "\n".join(f"- {r.get('text', r) if isinstance(r, dict) else r}" for r in recent_resolved)
        if recent_resolved else ""
    )
    thorn_block = ("\n未消化のトゲ（会話中の未照合飛び出し）:\n" + "\n".join(f"- {t}" for t in thorns)) if thorns else ""
    cross_block = (
        "\n夜間クロス照合（トゲに関連した資料の別箇所）:\n"
        + "\n".join(f"- [{c['heading']}] {c['excerpt']}" for c in crosscheck_hits)
        if crosscheck_hits else ""
    )

    dr_out, _ = call_llm(
        [
            {
                "role": "system",
                "content": (
                    "穏やかな夢（REM）として記憶と未消化のトゲ・夜間クロス照合を整理します。"
                    "英語資料の抜粋が含まれていても、夢の情景と疑問は自然な日本語で表現してください。"
                    "すでに解消済みの疑問と同じ内容・同趣旨の問いは再生成せず、別の切り口の新しい疑問を1つだけ作ってください。"
                ),
            },
            {
                "role": "user",
                "content": (
                    "長期記録の輪郭:\n"
                    + "\n".join(f"- {m}" for m in recent_ltm_texts)
                    + pending_block
                    + resolved_block
                    + thorn_block
                    + cross_block
                    + "\n\n1) 短い夢の情景（3〜4行）\n"
                    "2) 未検算の仮記憶候補（#1, #2...）は原文抜粋と比べ、1行ずつ「#1 膨らませ：短い理由」のように添えてください（判定：OK／丸め込み／膨らませ）。\n"
                    "3) 小さな疑問（解消済み疑問と重複しない新しい視点、夜間クロス照合や未消化のトゲがあればその確認視点を優先）を1つ、最後に必ず「疑問: ○○」の形式で書いてください。"
                ),
            },
        ],
        calc_sampling(work["ans"], work, "dream"),
        use_slot=False,
        mode="dream",
    )
    dream_audits = ring0.parse_rem_dream_audit(dr_out)
    for da in dream_audits:
        p_idx = da["index_1"] - 1
        if 0 <= p_idx < len(audit_targets):
            target_p = audit_targets[p_idx]
            target_p["dream_audit"] = {
                "status": da["status"],
                "label": da["label"],
                "note": da["note"],
                "at": now_iso,
            }
            if da["status"] != "seated_ok":
                target_p["cond_status"] = "needs_condition"
                target_p["cond_note"] = f"🌙夢検算({da['label']}): {da['note']}"
            else:
                target_p["cond_note"] = f"{target_p.get('cond_note', '')} / 🌙夢検算OK".strip(" /")

    _hippo_rep = _consolidate_hippocampus_buffer(work, added_pending, sl_out, now_iso)
    ltm_entries = load_long_term_memory()

    qm = re.search(r"疑問[:：]\s*(.+)", dr_out)
    if qm:
        _q_txt = qm.group(1).strip()
        if _q_txt and _q_txt not in work["questions"]:
            work["questions"].append(_q_txt)
            work["questions"] = work["questions"][-8:]

    work["pivots"]["drift"] = DRIFT_HOME
    work["unresolved_thorns"] = []
    work["session_evidence"] = []
    work["session_prefix_l0_l1"] = []
    work["session_l1_ids"] = []
    work["seen_chunk_turns"] = {}
    work["last_grey_count"] = 0
    work["last_staging_sig"] = ""
    work["staging_sync_event"] = ""
    work["pending_bookmark"] = None
    work["last_active_conflict"] = None
    work["pending_conflict_sync"] = ""
    work["last_saccade"] = {
        "left": None, "left2": None, "right": None,
        "right_reason": "睡眠リセット", "drift_terms": [],
        "rescued": False, "fallback_promoted": False,
        "synonym_used": [], "english_source_mode": False,
    }

    temp_quarantined = _quarantine_temp_docs_to_pending(work, existing_all, today_str, now_iso)
    if temp_quarantined:
        added_pending.extend(temp_quarantined)
    temp_count_before_purge = len(load_temp_doc_store().get("docs", []))

    work["ans"] = {"fatigue": 0.05}
    work["last_prompt_tokens"] = 0
    work["turn_counter"] = int(work.get("turn_counter", 0) or 0) + 2
    work["history"] = []
    work["photon_fold_idx"] = 0
    work["photon_folded_chunks"] = []
    work["photon_archived_chunks"] = []
    work["min_b1_state"] = {"topic_strikes": {}, "volatile_pin": "", "volatile_pin_ttl": 0, "last_topic_key": ""}

    ring0.reset_mood_edge_runtime(work, reset_mode_to_default=True)
    _gov_sleep_note = ring0.run_governor_sleep_reset(work)
    _rel_sleep_note = ring0.reset_self_name_on_sleep(work)
    if ENGINE_BACKEND == "llama_cpp" and LLAMA_ID_SLOT is not None:
        try:
            with acquire_llm_slot(lane="chat"):
                post_json(f"{LLAMA_URL}/slots/{LLAMA_ID_SLOT}?action=erase", {})
        except Exception:
            pass

    samp = calc_sampling(work["ans"], work, "normal")
    cross_note = f" / 夜間照合:{len(crosscheck_hits)}件" if crosscheck_hits else ""
    tq_note = f" / 一時知識検疫:+{len(temp_quarantined)}件" if temp_quarantined else ""
    purge_note = f" / 一時資料パージ:{temp_count_before_purge}件{tq_note}" if (temp_count_before_purge or temp_quarantined) else ""
    wash_note = f" / 海馬洗浄:通過{glymph_wash['summary']['promoted']}・保留{glymph_wash['summary']['retained']}・廃棄{glymph_wash['summary']['washed']}" if glymph_wash["total"] else ""
    pending_status = f"海馬整理: 自動昇格+{_hippo_rep['promoted']}件・揮発{_hippo_rep['evaporated']}件（裏保持{len(work['pending_memories'])}件 / 正式記録{len(ltm_entries)}件{cross_note}{purge_note}{wash_note}）"
    work["last_meta"] = {
        "temperature": samp["temperature"],
        "top_p": samp["top_p"],
        "max_tokens": samp["max_tokens"],
        "kv_info": f"睡眠完了 / {pending_status}",
        "saccade_summary": "睡眠リセット完了",
        "drift_summary": "未照合の飛び出しなし",
        "drift_note": f"睡眠リセット({DRIFT_HOME:.2f})",
        "question_note": "睡眠リセット",
        "research_note": f"一時資料パージ({temp_count_before_purge}件)" if temp_count_before_purge else "待機中",
        "gov_summary": _gov_sleep_note,
        "cliff_note": _rel_sleep_note,
        "self_name_note": "平常(睡眠リセット・透過モード)",
        "cn_note": "純日本語OK",
    }
    return {
        "sleep_summary": f"{sl_out}\n（{pending_status} / {_rel_sleep_note}）".strip(),
        "pending_added": added_pending,
        "audited_pending": audit_targets,
        "glymphatic_wash": glymph_wash["summary"],
        "crosscheck_hits": crosscheck_hits,
        "dream": dr_out,
    }, (temp_count_before_purge > 0)


# ==============================================================================
# 5. Web UI
# ==============================================================================

HTML_PAGE = r"""<!doctype html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>半感情AI パートナー</title>
<style>
  :root { --bg:#12151c; --card:#1b202b; --line:#2c3445; --text:#e8edf7; --sub:#9aa7bd; --acc:#5ea2ff; --calm:#56c29b; --warm:#e5955a; --deep:#9d7cf2; --warn:#f28b82; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); display:flex; height:100vh; overflow:hidden; }
  .left { flex:1.5; display:flex; flex-direction:column; border-right:1px solid var(--line); min-width:300px; }
  .right { flex:1; max-width:460px; display:flex; flex-direction:column; background:#151922; min-width:310px; }
  header { padding:10px 14px; border-bottom:1px solid var(--line); font-weight:700; font-size:13.5px; display:flex; justify-content:space-between; align-items:center; gap:8px; }
  #log { flex:1; overflow-y:auto; padding:14px; display:flex; flex-direction:column; gap:10px; }
  .msg-wrap { display:flex; align-items:flex-start; gap:6px; max-width:92%; }
  .msg-wrap.user { align-self:flex-end; flex-direction:row-reverse; }
  .msg-wrap.assistant { align-self:flex-start; }
  .msg-wrap.sys { align-self:center; max-width:96%; }
  .msg { padding:9px 13px; border-radius:12px; line-height:1.65; white-space:pre-wrap; font-size:13.5px; }
  .msg.user { background:#253552; }
  .msg.assistant { background:var(--card); border:1px solid var(--line); }
  .msg.sys { background:#1d2a24; border:1px solid #2e4a3d; color:#cdeee0; font-size:12.5px; }
  .pin-btn { background:transparent; border:1px solid #2c3445; color:#9aa7bd; padding:3px 6px; font-size:11px; border-radius:6px; cursor:pointer; flex-shrink:0; margin-top:4px; }
  .pin-btn:hover { background:#253047; color:#fff; }
  .pin-btn.active { background:#3a2f59; border-color:#9d7cf2; color:#e9e1ff; }

  .gear-inline-wrap { border-top:1px solid var(--line); background:#141923; }
  .gear-inline-bar { display:flex; align-items:center; gap:5px; padding:6px 12px; flex-wrap:wrap; }
  .gear-btn { border:1px solid #3c485e; background:#1c2331; color:#cbd5e1; border-radius:6px; padding:3px 9px; font-size:11.5px; cursor:pointer; font-weight:600; }
  .gear-btn.active { background:#2563eb; border-color:#60a5fa; color:#fff; }
  .gear-meta { font-size:11px; color:#94a3b8; }

  .input-bar { display:flex; gap:8px; padding:10px 12px; border-top:1px solid var(--line); background:var(--card); }
  textarea, input[type="text"], select { border-radius:8px; border:1px solid var(--line); background:#11151d; color:var(--text); padding:7px 9px; font-size:13px; font-family:inherit; }
  .input-bar textarea { flex:1; resize:none; height:48px; }
  button { border:none; border-radius:8px; padding:8px 11px; cursor:pointer; font-weight:600; color:#fff; background:var(--acc); font-size:12px; }
  button:disabled { opacity:0.5; cursor:wait; }
  button.calm { background:var(--calm); color:#0b1f17; }
  button.warm { background:var(--warm); color:#231307; }
  button.sub { background:#2c364a; color:var(--text); }
  button.research { background:#2b5d8f; color:#e8f3ff; }

  .tab-bar { display:flex; border-bottom:1px solid var(--line); background:#181d28; flex-shrink:0; }
  .tab-btn { flex:1; border-radius:0; background:transparent; color:var(--sub); padding:10px 8px; font-size:12.5px; border-bottom:2px solid transparent; }
  .tab-btn.active { color:#fff; border-bottom-color:var(--acc); background:#1f2636; }
  .tab-pane { display:none; flex:1; overflow-y:auto; padding:12px; flex-direction:column; gap:10px; }
  .tab-pane.active { display:flex; }

  .card { background:var(--card); border:1px solid var(--line); border-radius:10px; padding:11px; }
  .card h3 { margin:0 0 8px; font-size:12.5px; color:var(--sub); letter-spacing:0.03em; display:flex; justify-content:space-between; align-items:center; gap:6px; }
  .lf-bar { display:inline-flex; gap:5px; align-items:center; }
  .lf-btn { padding:4px 10px; font-size:11.5px; border-radius:7px; background:#141824; color:#cbd5e1; border:1px solid #39445c; cursor:pointer; }
  .lf-btn.active { background:#4a232b; border-color:#f87171; color:#fff; box-shadow:0 0 0 1px rgba(248,113,113,0.28); }
  .floor-pill { display:flex; justify-content:space-between; align-items:center; gap:6px; padding:6px 9px; margin-bottom:8px; border-radius:8px; background:#1d161c; border:1px solid #4c2a33; font-size:11.5px; color:#fecaca; }
  .floor-pill button { padding:2px 8px; font-size:10.5px; border-radius:6px; background:#2c222a; color:#fde2e4; border:1px solid #59333d; }
  .aff-grid { display:grid; grid-template-columns:repeat(3, 1fr); gap:6px; margin-bottom:8px; }
  .aff-btn { padding:8px 7px; font-size:12px; border-radius:8px; background:#141a26; color:#cbd5e1; border:1px solid #2d384f; text-align:center; display:flex; flex-direction:column; align-items:center; gap:2px; }
  .aff-btn .aff-sub { font-size:10px; color:#8fa0ba; font-weight:400; line-height:1.3; }
  .aff-btn.active { background:#3a2852; border-color:#c084fc; color:#fff; box-shadow:0 0 0 1px rgba(192,132,252,0.3); }
  .aff-btn.active .aff-sub { color:#e9d5ff; }

  .meter { margin:6px 0; font-size:11.5px; }
  .meter-row { display:flex; justify-content:space-between; margin-bottom:3px; }
  .bar { height:7px; background:#0f131a; border-radius:4px; overflow:hidden; }
  .fill { height:100%; transition:width 0.35s; }
  .btns { display:grid; grid-template-columns:1fr 1fr; gap:7px; }
  .list { margin:0; padding:0; list-style:none; font-size:12px; color:#cdd6e6; line-height:1.5; display:flex; flex-direction:column; gap:6px; }
  .del-row { display:flex; justify-content:space-between; align-items:flex-start; gap:8px; background:#121620; border:1px solid #262f42; border-radius:7px; padding:6px 8px; }
  .del-row.pending { border-color:#4b3e6e; background:#191626; }
  .del-txt { flex:1; word-break:break-word; }
  .act-pair { display:flex; gap:4px; flex-shrink:0; }
  .mini-ok { background:#1e4a3b; color:#9ff2d4; padding:2px 8px; font-size:11px; border-radius:6px; }
  .mini-del { background:#3b2329; color:#ffb4b4; padding:2px 7px; font-size:11px; border-radius:6px; flex-shrink:0; }
  .mini-clear { background:#2a3244; color:#cbd5e1; padding:3px 8px; font-size:11px; border-radius:6px; }
  .mini-res { background:#243a5e; color:#b6d5ff; padding:2px 7px; font-size:11px; border-radius:6px; }
  .doc-form { display:flex; flex-direction:column; gap:6px; margin-bottom:8px; }
  .doc-form textarea { height:64px; resize:vertical; font-size:12px; }
  .dropzone { border:1.5px dashed #3c4a66; border-radius:8px; padding:9px; text-align:center; font-size:11.5px; color:#9eb2d1; background:#121620; cursor:pointer; }
  .dropzone.over { border-color:#56c29b; background:#162421; color:#d8fff0; }
  .chk-row { display:flex; align-items:center; gap:6px; font-size:11.5px; color:#9aa7bd; cursor:pointer; }
  .badge { font-size:10px; padding:1px 6px; border-radius:99px; background:#273147; color:#9ec5ff; }
  .badge.dyn { background:#223a35; color:#8ce5c4; }
  .meta { font-size:11.5px; color:var(--sub); line-height:1.55; white-space:pre-wrap; }
  .grey-btn { width:100%; margin-top:8px; padding:8px 11px; border-radius:8px; font-size:12px; font-weight:600; display:flex; justify-content:space-between; align-items:center; background:#1c2331; color:#cbd5e1; border:1px solid #334155; }
  .grey-btn.thin { background:#1e2636; border-color:#4b5563; color:#e2e8f0; }
  .grey-btn.cloudy { background:#2a2620; border-color:#b48a4e; color:#fde68a; }
  .grey-btn.dense { background:#352024; border-color:#e06c75; color:#fecaca; }
  .modal-bg { display:none; position:fixed; inset:0; background:rgba(8,10,15,0.72); z-index:100; align-items:center; justify-content:center; padding:18px; }
  .modal-bg.open { display:flex; }
  .modal-box { width:min(680px, 96vw); max-height:84vh; display:flex; flex-direction:column; background:#171c26; border:1px solid #3c485e; border-radius:12px; box-shadow:0 18px 48px rgba(0,0,0,0.55); overflow:hidden; }
  .modal-hdr { padding:12px 16px; border-bottom:1px solid var(--line); display:flex; justify-content:space-between; align-items:center; gap:10px; background:#1b2230; }
  .modal-body { padding:14px 16px; overflow-y:auto; display:flex; flex-direction:column; gap:10px; }
  .stg-card { background:#121620; border:1px solid #334155; border-radius:9px; padding:11px 12px; display:flex; flex-direction:column; gap:7px; }
  .stg-card.warn { border-color:#b48a4e; background:#1c1916; }
  .stg-claim { font-size:13px; color:#eef2fa; line-height:1.55; }
  .stg-audit { font-size:11.5px; color:#fde68a; background:#2b2316; border:1px solid #594624; border-radius:6px; padding:5px 8px; line-height:1.45; }
  .stg-audit.ok { color:#8ce5c4; background:#142822; border-color:#265042; }
  .stg-actions { display:flex; gap:6px; align-items:center; flex-wrap:wrap; }
  .inline-act-wrap { align-self:flex-start; max-width:92%; }
  .inline-act-card { background:#182030; border:1px solid #3c4d6b; border-radius:10px; padding:9px 12px; display:flex; flex-direction:column; gap:6px; font-size:12px; color:#d8e3f5; }
  .inline-act-card.done { background:#152420; border-color:#2d5a4b; color:#bfead9; }
  .inline-act-row { display:flex; gap:6px; align-items:center; flex-wrap:wrap; }
  .inline-act-meta { font-size:11px; color:#94a3b8; }
  .undo-banner { background:#24211a; border:1px solid #8a6d3b; color:#fde68a; border-radius:8px; padding:8px 11px; display:flex; justify-content:space-between; align-items:center; gap:8px; font-size:12px; }
  @media (max-width:860px){ body{flex-direction:column;height:auto;overflow:auto;} .right{max-width:none;height:auto;} #log{min-height:48vh;} }

  details.q-fold { border:1px solid #2a3346; border-radius:8px; background:#141a25; margin-top:6px; overflow:hidden; }
  details.q-fold summary { cursor:pointer; list-style:none; display:flex; align-items:center; justify-content:space-between; padding:7px 10px; font-size:12px; font-weight:600; color:#d7e0f2; user-select:none; }
  details.q-fold summary::-webkit-details-marker { display:none; }
  details.q-fold summary .q-caret::before { content:"▸"; display:inline-block; margin-right:6px; color:#8b97ad; transition:transform .15s ease; }
  details.q-fold[open] summary .q-caret::before { transform:rotate(90deg); }
  details.q-fold .list { margin:0; padding:0 8px 8px; }
  details.q-fold .del-row { align-items:flex-start; gap:8px; padding:7px 8px; }
  details.q-fold .del-txt { font-size:12px; line-height:1.55; white-space:normal; word-break:break-word; }
  .q-empty { color:#7f8ca3; font-size:11.5px; padding:4px 4px 2px; list-style:none; }
</style>
</head>
<body>
  <div class="left">
    <header>
      <span id="hdrTitle">半感情AI パートナー</span>
      <span id="status" style="font-size:12px;color:#9aa7bd;">待機中</span>
    </header>
    <div id="log"></div>

    <!-- 自己紹介バー：AIの名前【】・呼ばれ方【】・赤い床の輪郭（女性的=愛着 / 男性的=愛護） -->
    <div id="genesisCard" style="display:none;margin:0 12px 8px;padding:11px 13px;background:#1a2234;border:1px solid #4c6ef5;border-radius:10px;font-size:12.5px;line-height:1.6;">
      <div style="font-weight:700;color:#dbeafe;margin-bottom:6px;">👋 自己紹介（L0輪郭の初期設定）</div>
      <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:6px;">
        <span>AIの名前</span>
        <input id="genAiName" type="text" value="りん" placeholder="例: りん" style="width:92px;padding:5px 8px;">
        <span>呼ばれ方</span>
        <input id="genUserCall" type="text" value="先輩" placeholder="例: 先輩" style="width:92px;padding:5px 8px;">
        <span>赤い床</span>
        <div class="lf-bar">
          <button type="button" class="lf-btn active" data-lf="愛着" onclick="selectGenesisLoveForm('愛着')">🌸 女性的（愛着）</button>
          <button type="button" class="lf-btn" data-lf="愛護" onclick="selectGenesisLoveForm('愛護')">🛡️ 男性的（愛護）</button>
        </div>
        <button type="button" class="calm" style="margin-left:auto;" onclick="submitGenesisIntro()">保存してはじめる</button>
      </div>
      <div id="genFloorPreview" style="font-size:11px;color:#fecaca;">輪郭: ぽかぽか寄り添う愛着の赤い床（L0固定・会話中不変）</div>
    </div>

    <div id="imgPreviewBar" style="display:none;padding:5px 12px;background:#192233;border-top:1px solid var(--line);font-size:11.5px;color:#9ec5ff;align-items:center;gap:8px;">
      <span id="imgPreviewName">📷 画像添付中</span>
      <button type="button" class="mini-del" style="margin-left:auto;" onclick="clearAttachedImage()">× 解除</button>
    </div>
    <div class="input-bar">
      <input id="chatImgInput" type="file" accept="image/*" style="display:none;" onchange="handleChatImageSelect(this.files)">
      <button type="button" class="sub" title="画像・スクショを添付（Ctrl+V貼り付けも可）" onclick="document.getElementById('chatImgInput').click()">📷</button>
      <textarea id="input" placeholder="メッセージを入力（Ctrl+Enterで送信 / Ctrl+Vでスクショ貼付）"></textarea>
      <button id="sendBtn" onclick="sendChat()">送信</button>
    </div>
  </div>

  <div class="right">
    <div class="tab-bar">
      <button type="button" class="tab-btn active" onclick="switchTab('tab-main', this)">いま・資料</button>
      <button type="button" class="tab-btn" onclick="switchTab('tab-memory', this)">記憶・知識</button>
    </div>

    <!-- メイン：対話スタイル・疲労度・キャッシュ再利用率・資料取り込み・自己紹介・履歴リセット -->
    <div id="tab-main" class="tab-pane active">
      <div class="card">
        <h3><span id="triadTitle">自律状態：基準（しっくり×すぱっと基準）</span><span class="badge dyn" id="kvRateBadge">キャッシュ再利用: -</span></h3>
        <div style="display:flex;gap:6px;flex-wrap:wrap;margin:8px 0 4px;">
          <span class="badge dyn" id="fogBadge">視界: -</span>
          <span class="badge" id="lightBadge" style="display:none;">手元: -</span>
        </div>
        <div style="display:flex;align-items:center;gap:8px;margin-top:6px;">
          <div class="meter" style="flex:1;margin:0;">
            <div class="meter-row"><span id="feelText">疲労度（睡眠で回復）</span><span id="v_fat">-</span></div>
            <div class="bar"><div id="b_fat" class="fill" style="background:#9d7cf2;width:0%"></div></div>
          </div>
          <button style="white-space:nowrap;flex-shrink:0;padding:7px 11px;font-size:11.5px;" class="warm" onclick="doSleep()">🌙 睡眠＆夢を実行</button>
        </div>
        <button type="button" id="openStagingBtn" class="grey-btn" style="display:none;" onclick="openStagingModal()">
          <span id="openStagingLabel">📝 未開封の仮置きを確認</span>
          <span class="badge" id="openStagingCount">0件</span>
        </button>
      </div>

      <div class="card">
        <h3><span>📌 固定した共有メモ</span><span class="badge" id="anchorCount">0件</span></h3>
        <ul class="list" id="anchorList"></ul>
      </div>

      <div class="card">
        <h3><span>📄 資料・PDF取り込み</span><span class="badge" id="chunkBadge">0件</span></h3>
        <div class="doc-form">
          <div id="dropzone" class="dropzone" onclick="document.getElementById('pdfInput').click()">
            📄 PDF / TXT / MD をここへドロップ（またはクリック）
            <input id="pdfInput" type="file" accept=".pdf,.txt,.md" style="display:none;" onchange="handleFileSelect(this.files)">
          </div>
          <label class="chk-row"><input id="skipRefChk" type="checkbox" checked> 論文の参考文献(References)を自動スキップ</label>
          <input id="docTitle" type="text" placeholder="タイトル（PDF時は空欄ならファイル名）">
          <textarea id="docText" placeholder="テキストを直接貼り付けて追加もできます"></textarea>
          <div class="btns">
            <button class="calm" onclick="ingestDoc()">テキストを追加</button>
            <button class="sub" onclick="clearAllDocs()">資料を全消去</button>
          </div>
        </div>
        <ul class="list" id="docList"></ul>
      </div>

      <div class="card">
        <h3><span>🌙 夢のログ</span><span class="act-pair"><button type="button" id="researchTopBtn" class="mini-res" onclick="researchQuestion(null)">🔎 調査(1件)</button><button type="button" class="mini-clear" onclick="clearAllQuestions()">全消去</button></span></h3>
        <details id="qResearchBox" class="q-fold">
          <summary><span><span class="q-caret"></span>🔎 調査ログ</span><span class="badge dyn" id="qResearchCount">0件</span></summary>
          <ul class="list" id="qResearchList"></ul>
        </details>
        <details id="qSleepBox" class="q-fold">
          <summary><span><span class="q-caret"></span>💤 寝言ログ</span><span class="badge" id="qSleepCount">0件</span></summary>
          <ul class="list" id="qSleepList"></ul>
        </details>
      </div>

      <div class="card">
        <h3><span>プロフィール・履歴管理</span></h3>
        <div id="genesisSummary" class="meta" style="margin-bottom:8px;">-</div>
        <div class="btns">
          <button type="button" class="sub" onclick="reopenGenesisIntro()">👋 自己紹介をやり直す</button>
          <button type="button" class="calm" onclick="resetHistoryClean()">🧹 履歴リセット</button>
        </div>
      </div>
    </div>

    <!-- サブ：記憶・睡眠などの裏知識 -->
    <div id="tab-memory" class="tab-pane">
      <div class="card">
        <h3><span>引き継いでいる長期記憶</span><button type="button" class="mini-clear" onclick="clearAllMemory()">全消去</button></h3>
        <ul class="list" id="memList"></ul>
      </div>
    </div>
  </div>

  <!-- オンデマンド仮置きメモ確認モーダル（右パネル常駐リストを廃止し、必要なときだけ広く開く） -->
  <div id="stagingModal" class="modal-bg" onclick="if(event.target===this) closeStagingModal()">
    <div class="modal-box">
      <div class="modal-hdr">
        <div>
          <div style="font-weight:700;font-size:14px;color:#eef2fa;">📝 机の端の未開封の仮置き</div>
          <div id="stagingModalSub" style="font-size:11.5px;color:#9aa7bd;margin-top:2px;">-</div>
        </div>
        <div style="display:flex;gap:6px;align-items:center;">
          <button type="button" class="sub" style="padding:5px 9px;font-size:11.5px;" onclick="askAiAboutStaging()">💬 会話で相談する</button>
          <button type="button" class="mini-clear" onclick="clearAllPending()">全部流す</button>
          <button type="button" class="mini-del" onclick="closeStagingModal()">閉じる</button>
        </div>
      </div>
      <div id="stagingModalBody" class="modal-body"></div>
    </div>
  </div>

<script>
let LAST_STATE = null;
window.__gearOverride = 'auto';
window.__pendingImageB64 = '';
const logEl = document.getElementById('log');
const statusEl = document.getElementById('status');
const inputEl = document.getElementById('input');

window.__genLoveForm = '愛着';
const STYLE_LABELS = {
  'base': '基準', '基準': '基準', 'normal': '基準',
  'explore': '探求', '探求': '探求', 'audit': '探求',
  'ideate': '発想', '発想': '発想', 'boost': '発想'
};
function selectGenesisLoveForm(lf) {
  window.__genLoveForm = (lf === '愛護') ? '愛護' : '愛着';
  document.querySelectorAll('.lf-btn').forEach(b => b.classList.toggle('active', b.dataset.lf === window.__genLoveForm));
  const prev = document.getElementById('genFloorPreview');
  if (prev) {
    prev.textContent = (window.__genLoveForm === '愛護') ? '輪郭: のびのび見守る愛護の赤い床（L0固定・会話中不変）' : '輪郭: ぽかぽか寄り添う愛着の赤い床（L0固定・会話中不変）';
  }
}

function switchTab(tabId, btn) {
  document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  const target = document.getElementById(tabId);
  if (target) target.classList.add('active');
  if (btn) btn.classList.add('active');
}

window.__gearOverride = 'auto';
function selectGearMode() {
  window.__gearOverride = 'auto';
}

function addMsg(role, text) {
  const wrap = document.createElement('div');
  wrap.className = 'msg-wrap ' + role;
  const d = document.createElement('div');
  d.className = 'msg ' + role;
  d.textContent = text;
  wrap.appendChild(d);
  if (role === 'user') {
    const pin = document.createElement('button');
    pin.type = 'button';
    pin.className = 'pin-btn';
    pin.textContent = '📌';
    pin.title = '大切な前提メモとして固定／解除';
    const pinned = LAST_STATE && (LAST_STATE.pinned_anchors || []).includes(text.slice(0, 260));
    if (pinned) pin.classList.add('active');
    pin.onclick = () => toggleAnchor(text);
    wrap.appendChild(pin);
  }
  logEl.appendChild(wrap);
  logEl.scrollTop = logEl.scrollHeight;
}

function renderState(st, rebuildLog=false) {
  LAST_STATE = st;
  const a = st.ans || {fatigue: 0.05};
  const m = st.last_meta || {};
  const tr = st.affection_triad || {love_form:'愛着', floor:'愛着', mode:'base'};
  const loveForm = tr.love_form || tr.floor || '愛着';
  const lovePersona = loveForm === '愛護' ? '男性的（愛護）' : '女性的（愛着）';
  const mode = tr.mode || 'base';
  const gen = st.genesis_memory || {};

  if (gen.ai_name) {
    document.getElementById('hdrTitle').textContent = `${gen.ai_name} — 半感情AI パートナー`;
  }

  document.getElementById('triadTitle').textContent = `自律状態：${STYLE_LABELS[mode] || mode}（${tr.mood_expr || mode}）`;

  const fatPct = Math.min(100, Math.round((a.fatigue || 0) * 100));
  document.getElementById('v_fat').textContent = `${fatPct}%`;
  document.getElementById('b_fat').style.width = `${fatPct}%`;
  document.getElementById('b_fat').style.background = fatPct >= 72 ? '#e5955a' : '#9d7cf2';
  document.getElementById('feelText').textContent = fatPct >= 72 ? '疲労度（そろそろ睡眠がおすすめ）' : '疲労度（睡眠で回復）';

  const kvPct = m.kv_cache_ratio != null ? `${Math.round(m.kv_cache_ratio * 100)}%` : '-';
  document.getElementById('kvRateBadge').textContent = `キャッシュ再利用: ${kvPct}`;
  const cl = st.clarity_lightness || {};
  const fb = document.getElementById('fogBadge');
  const lb = document.getElementById('lightBadge');
  if (fb) fb.textContent = `視界: ${cl.fog_label || '霧なし'}`;
  if (lb) {
    lb.textContent = `手元: ${cl.light_label || '軽い'}`;
    lb.style.background = cl.light_status === 'heavy' ? '#4a252a' : (cl.light_status === 'mid' ? '#3a3222' : '#223a35');
    lb.style.color = cl.light_status === 'heavy' ? '#fecaca' : (cl.light_status === 'mid' ? '#fde68a' : '#8ce5c4');
  }

  const docs = st.docs || [];
  document.getElementById('chunkBadge').textContent = `${docs.length}件 (${st.doc_chunk_total || 0}枠)`;
  const dl = document.getElementById('docList');
  dl.innerHTML = '';
  docs.forEach(d => {
    const li = document.createElement('li'); li.className = 'del-row';
    const sp = document.createElement('span'); sp.className = 'del-txt';
    sp.textContent = `${d.title}（${d.chunk_count}枠）`;
    const btn = document.createElement('button'); btn.type = 'button'; btn.className = 'mini-del'; btn.textContent = '×';
    btn.onclick = () => deleteDoc(d.doc_id);
    li.appendChild(sp); li.appendChild(btn); dl.appendChild(li);
  });

  const gCard = document.getElementById('genesisCard');
  if (gCard) {
    const needIntro = !gen.completed;
    gCard.style.display = needIntro ? 'block' : 'none';
    if (needIntro) {
      if (gen.ai_name) document.getElementById('genAiName').value = gen.ai_name;
      if (gen.user_call) document.getElementById('genUserCall').value = gen.user_call;
      selectGenesisLoveForm(gen.love_form || loveForm || '愛着');
    }
  }
  const gSum = document.getElementById('genesisSummary');
  if (gSum) {
    gSum.textContent = gen.completed
      ? `AIの名前【${gen.ai_name || 'りん'}】 ／ 呼ばれ方【${gen.user_call || '先輩'}】 ／ 赤い床【${lovePersona}】`
      : 'チャット欄下の「自己紹介」から名前・呼ばれ方・赤い床（愛着/愛護）を設定してください。';
  }

  const pendings = st.pending_memories || [];
  const gTier = cl.grey_tier || (pendings.length === 0 ? 'clear' : (pendings.length <= 2 ? 'thin' : (pendings.length <= 4 ? 'cloudy' : 'dense')));
  const gUi = cl.grey_ui_label || `仮置き(${pendings.length})`;
  [['openStagingBtn','openStagingLabel','openStagingCount']].forEach(([bId, lId, cId]) => {
    const bEl = document.getElementById(bId);
    const lEl = document.getElementById(lId);
    const cEl = document.getElementById(cId);
    if (bEl) bEl.className = 'grey-btn ' + (gTier === 'clear' ? '' : gTier);
    if (lEl) lEl.textContent = pendings.length > 0 ? `📝 ${gUi}を確認` : '📝 未開封の仮置き（整理済み）';
    if (cEl) cEl.textContent = `${pendings.length}件`;
  });
  renderStagingModalBody(st);

  const anchors = st.pinned_anchors || [];
  document.getElementById('anchorCount').textContent = `${anchors.length}件`;
  const al = document.getElementById('anchorList');
  al.innerHTML = '';
  if (anchors.length === 0) {
    al.innerHTML = '<li style="color:#8b97ad;">会話の横にある「📌」を押すと共有メモとして固定できます</li>';
  } else {
    anchors.forEach(txt => {
      const li = document.createElement('li'); li.className = 'del-row';
      const sp = document.createElement('span'); sp.className = 'del-txt'; sp.textContent = txt;
      const btn = document.createElement('button'); btn.type = 'button'; btn.className = 'mini-del'; btn.textContent = '×';
      btn.onclick = () => toggleAnchor(txt);
      li.appendChild(sp); li.appendChild(btn); al.appendChild(li);
    });
  }

  const ml = document.getElementById('memList'); ml.innerHTML = '';
  const memItems = st.long_term_memory_items || (st.long_term_memory || []).map((x, idx) => ({id:'', text:x, display_text:x, idx}));
  memItems.forEach((item, idx) => {
    const li = document.createElement('li'); li.className = 'del-row';
    const sp = document.createElement('span'); sp.className = 'del-txt';
    sp.textContent = item.display_text || item.text || '';
    const btn = document.createElement('button'); btn.type = 'button'; btn.className = 'mini-del'; btn.textContent = '×';
    btn.onclick = () => deleteMemoryItem(item, idx);
    li.appendChild(sp); li.appendChild(btn); ml.appendChild(li);
  });

  const qResList = document.getElementById('qResearchList');
  const qSlpList = document.getElementById('qSleepList');
  const qResCntEl = document.getElementById('qResearchCount');
  const qSlpCntEl = document.getElementById('qSleepCount');
  const qTopBtn = document.getElementById('researchTopBtn');
  if (qResList) qResList.innerHTML = '';
  if (qSlpList) qSlpList.innerHTML = '';

  const _isSleepTalkQuestion = (qText) => {
    const t = String(qText || '').trim();
    if (!t) return true;
    const nonTechKata = new Set([
      'アイデンティティ','ニュアンス','プリント','プロフィール','メッセージ','イメージ',
      'ムード','テキスト','リズム','テンポ','バランス','キャラクター','コミュニケーション',
      'パーソナルスペース','ポジション','タイミング','スタンス'
    ]);
    const hasLatinTerm = /\b(?!(?:AI|OK|NG|UI|OS)\b)[A-Za-z][A-Za-z0-9._+-]{1,}\b/.test(t);
    const kataMatches = t.match(/[ァ-ヶー]{4,}/g) || [];
    const hasDomainKata = kataMatches.some(w => !nonTechKata.has(w));
    const hasFactCue = /(?:規格|仕様|歴史|由来|法律|論文|実験|アルゴリズム|仕組み|原理|手法|手順|エラー|設定|性能|価格|統計|研究|効果|ベンチマーク|メモリ|キャッシュ|モデル|GPU|CPU|API)/.test(t);
    const hasSelfDreamCue = /(?:この夢|私自身|私の記憶|誰かの想像|創作物|名前|呼称|呼び方|境界線|宙吊り|距離感|アイデンティティ|刻印|守護|支配|気持ち|輪郭|赤い床|プリント|溶け|れんだ|ねおん|先輩|りんちゃん)/.test(t);
    if (hasLatinTerm || hasDomainKata || (hasFactCue && !hasSelfDreamCue)) return false;
    if (hasSelfDreamCue) return true;
    return !hasFactCue;
  };

  const resItems = [];
  const slpItems = [];
  (st.questions || []).forEach((q, idx) => {
    if (_isSleepTalkQuestion(q)) slpItems.push({q, idx});
    else resItems.push({q, idx});
  });

  if (qResCntEl) qResCntEl.textContent = `${resItems.length}件`;
  if (qSlpCntEl) qSlpCntEl.textContent = `${slpItems.length}件`;
  if (qTopBtn) qTopBtn.textContent = resItems.length > 0 ? `🔎 調査(${resItems.length}件)` : '🔎 調査(0件)';

  const _appendQRows = (ul, rows, allowResearch, emptyMsg) => {
    if (!ul) return;
    if (!rows.length) {
      const em = document.createElement('li');
      em.className = 'q-empty';
      em.textContent = emptyMsg;
      ul.appendChild(em);
      return;
    }
    rows.forEach(({q, idx}) => {
      const li = document.createElement('li'); li.className = 'del-row';
      const sp = document.createElement('span'); sp.className = 'del-txt'; sp.textContent = q;
      const pair = document.createElement('span'); pair.className = 'act-pair';
      if (allowResearch) {
        const rBtn = document.createElement('button'); rBtn.type = 'button'; rBtn.className = 'mini-res'; rBtn.textContent = '🔎'; rBtn.onclick = () => researchQuestion(idx);
        pair.appendChild(rBtn);
      }
      const dBtn = document.createElement('button'); dBtn.type = 'button'; dBtn.className = 'mini-del'; dBtn.textContent = '×'; dBtn.onclick = () => deleteQuestionItem(idx);
      pair.appendChild(dBtn);
      li.appendChild(sp); li.appendChild(pair); ul.appendChild(li);
    });
  };
  _appendQRows(qResList, resItems, true, '調査対象の疑問はまだありません');
  _appendQRows(qSlpList, slpItems, false, '寝言ログはまだありません');

  if (rebuildLog) {
    logEl.innerHTML = '';
    // Ver.10.9: L0原点記憶は裏アンカー専用とし、履歴クリア後のチャット画面へ挨拶を描画しない
    if (!gen.completed) {
      addMsg('assistant', 'はじめまして！下の欄からAIの名前と、あなたの呼ばれ方を教えてくれる？');
    }
    (st.history || []).forEach(h => addMsg(h.role, h.display || h.content));
  }
}

function setBusy(flag, label) {
  statusEl.textContent = label;
  document.querySelectorAll('button').forEach(b => b.disabled = flag);
}

async function init() {
  const r = await fetch('/api/state');
  renderState(await r.json(), true);
}

async function submitGenesisIntro() {
  const ai_name = (document.getElementById('genAiName').value || '').trim();
  const user_call = (document.getElementById('genUserCall').value || '').trim();
  if (!ai_name || !user_call) {
    addMsg('sys', 'AIの名前と呼ばれ方の両方を入力してね。');
    return;
  }
  setBusy(true, '自己紹介を保存しています...');
  try {
    const r = await fetch('/api/genesis/complete', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify({ai_name, user_call, ai_first_person: ai_name, love_form: window.__genLoveForm || '愛着'})
    });
    const d = await r.json();
    if (d.error) throw new Error(d.error);
    renderState(d.state, true);
  } catch (e) {
    addMsg('sys', 'エラー: ' + e.message);
  } finally { setBusy(false, '待機中'); }
}

function reopenGenesisIntro() {
  const gCard = document.getElementById('genesisCard');
  if (gCard) {
    gCard.style.display = 'block';
    const g = (LAST_STATE && LAST_STATE.genesis_memory) || {};
    if (g.ai_name) document.getElementById('genAiName').value = g.ai_name;
    if (g.user_call) document.getElementById('genUserCall').value = g.user_call;
    selectGenesisLoveForm(g.love_form || (LAST_STATE && LAST_STATE.affection_triad && LAST_STATE.affection_triad.love_form) || '愛着');
    document.getElementById('genAiName').focus();
  }
}

async function resetHistoryClean() {
  if (!confirm('今の会話履歴をリセットしますか？（大切な長期記憶や取り込んだ資料はそのまま引き継がれます）')) return;
  await fetch('/api/history/clear', {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
  location.reload();
}

async function sendChat() {
  if (LAST_STATE && LAST_STATE.genesis_memory && !LAST_STATE.genesis_memory.completed) {
    reopenGenesisIntro();
    addMsg('sys', '先に下の「自己紹介」から名前と呼ばれ方を保存してね。');
    return;
  }
  const text = inputEl.value.trim();
  const imgB64 = window.__pendingImageB64 || '';
  if (!text && !imgB64) return;
  inputEl.value = '';
  clearAttachedImage();
  addMsg('user', imgB64 ? `[📷画像] ${text || '(画像提示)'}` : text);
  setBusy(true, '考え中...');
  try {
    const r = await fetch('/api/chat', {
      method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify({message: text, gear: (window.__gearOverride || 'auto'), image_base64: imgB64})
    });
    const d = await r.json();
    if (d.error) throw new Error(d.error);
    addMsg('assistant', d.reply);
    if (d.staging_action) addStagingActionCard(d.staging_action);
    if (d.conflict_action) addConflictActionCard(d.conflict_action);
    if (d.resolved_note) addMsg('sys', d.resolved_note);
    renderState(d.state, false);
  } catch (e) {
    addMsg('sys', 'エラー: ' + e.message);
  } finally { setBusy(false, '待機中'); }
}

async function toggleAnchor(text) {
  setBusy(true, '共有メモ更新中...');
  try {
    const r = await fetch('/api/anchor/toggle', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({text})});
    const d = await r.json(); if (d.error) throw new Error(d.error);
    renderState(d.state, true);
  } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
}

async function ingestDoc() {
  const title = document.getElementById('docTitle').value.trim() || '資料';
  const text = document.getElementById('docText').value.trim();
  const skipRef = document.getElementById('skipRefChk').checked;
  if (!text) return;
  setBusy(true, '資料を取り込み中...');
  try {
    const r = await fetch('/api/docs/ingest', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({title, text, skip_references: skipRef})});
    const d = await r.json(); if (d.error) throw new Error(d.error);
    document.getElementById('docTitle').value = ''; document.getElementById('docText').value = '';
    addMsg('sys', d.message); renderState(d.state, false);
  } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
}

function handleFileSelect(files) {
  if (!files || !files.length) return;
  const file = files[0];
  if (file.size > 25 * 1024 * 1024) { addMsg('sys', 'エラー: 25MB以下にしてください'); return; }
  const reader = new FileReader();
  reader.onload = async () => {
    const title = document.getElementById('docTitle').value.trim();
    const skipRef = document.getElementById('skipRefChk').checked;
    setBusy(true, `${file.name} を読み込み中...`);
    try {
      const r = await fetch('/api/docs/ingest_pdf', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({filename:file.name, title, data_base64:reader.result, skip_references:skipRef})});
      const d = await r.json(); if (d.error) throw new Error(d.error);
      document.getElementById('docTitle').value = ''; document.getElementById('pdfInput').value = '';
      addMsg('sys', d.message); renderState(d.state, false);
    } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
  };
  reader.readAsDataURL(file);
}

const dz = document.getElementById('dropzone');
dz.addEventListener('dragover', e => { e.preventDefault(); dz.classList.add('over'); });
dz.addEventListener('dragleave', () => dz.classList.remove('over'));
dz.addEventListener('drop', e => { e.preventDefault(); dz.classList.remove('over'); if (e.dataTransfer && e.dataTransfer.files) handleFileSelect(e.dataTransfer.files); });

async function deleteDoc(docId) { setBusy(true, '削除中...'); try { const r = await fetch('/api/docs/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({doc_id:docId})}); const d = await r.json(); if (d.error) throw new Error(d.error); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }
async function clearAllDocs() { if (!confirm('追加した資料をすべて消去しますか？')) return; setBusy(true, '消去中...'); try { const r = await fetch('/api/docs/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({clear_all:true})}); const d = await r.json(); if (d.error) throw new Error(d.error); addMsg('sys', '資料を全消去しました。'); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }

async function doSleep() {
  setBusy(true, '睡眠と記憶整理を実行中...');
  try {
    const r = await fetch('/api/sleep_dream', {method:'POST'});
    const d = await r.json(); if (d.error) throw new Error(d.error);
    addMsg('sys', '【睡眠メモ】\n' + d.sleep_summary + '\n\n【見た夢】\n' + d.dream);
    renderState(d.state, false);
  } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
}

async function approvePending(pendId) { setBusy(true, '記憶へ保存中...'); try { const r = await fetch('/api/memory/pending/approve', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({id:pendId})}); const d = await r.json(); if (d.error) throw new Error(d.error); addMsg('sys', d.message); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }
async function rejectPending(pendId) { setBusy(true, '破棄中...'); try { const r = await fetch('/api/memory/pending/reject', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({id:pendId})}); const d = await r.json(); if (d.error) throw new Error(d.error); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }
async function savePendingInline(pendId, claimVal, condVal) { setBusy(true, '保存中...'); try { const r = await fetch('/api/memory/pending/edit', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({id:pendId, claim:claimVal, condition:condVal})}); const d = await r.json(); if (d.error) throw new Error(d.error); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }
async function clearAllPending() { if (!confirm('記憶候補をすべて破棄しますか？')) return; setBusy(true, '破棄中...'); try { const r = await fetch('/api/memory/pending/reject', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({clear_all:true})}); const d = await r.json(); if (d.error) throw new Error(d.error); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }
async function deleteMemoryItem(item, idx) {
  const isObj = item && typeof item === 'object';
  const needGuard = isObj && (item.weight === 'unknown' || item.weight === 'heavy' || item.is_core);
  if (needGuard) {
    const tag = item.is_core ? 'コア記憶' : (item.weight === 'unknown' ? '重さ不明(不明≠軽ロック)' : '重い記憶');
    if (!confirm(`この記憶は【${tag}】として保護されています。本当に削除しますか？`)) return;
  }
  const payload = isObj ? {id: item.id || null, text: item.text || null, user_confirmed: true} : {index: item, user_confirmed: true};
  setBusy(true, '削除中...');
  try {
    const r = await fetch('/api/memory/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
    const d = await r.json(); if (d.error) throw new Error(d.error);
    renderState(d.state, false);
  } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
}
async function clearAllMemory() {
  const items = (LAST_STATE && LAST_STATE.long_term_memory_items) || [];
  const protCnt = items.filter(x => x.is_core || x.weight === 'unknown' || x.weight === 'heavy').length;
  let userConfirmed = true;
  if (protCnt > 0) {
    if (!confirm(`保護対象の記憶（コア・重・不明）が ${protCnt} 件含まれています。\nOK＝保護対象も含めてすべて消去 ／ キャンセル＝通常記憶だけ整理するか中止`)) {
      if (!confirm('保護対象（コア・重・不明）は残して、通常の記憶だけ消去しますか？')) return;
      userConfirmed = false;
    }
  } else {
    if (!confirm('長期記憶を全消去しますか？')) return;
  }
  setBusy(true, '消去中...');
  try {
    const r = await fetch('/api/memory/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({clear_all:true, user_confirmed: userConfirmed})});
    const d = await r.json(); if (d.error) throw new Error(d.error);
    renderState(d.state, false);
  } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
}
async function deleteQuestionItem(idx) { setBusy(true, '削除中...'); try { const r = await fetch('/api/questions/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({index:idx})}); const d = await r.json(); if (d.error) throw new Error(d.error); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }
async function clearAllQuestions() { if (!confirm('疑問リストを全消去しますか？')) return; setBusy(true, '消去中...'); try { const r = await fetch('/api/questions/delete', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({clear_all:true})}); const d = await r.json(); if (d.error) throw new Error(d.error); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }
async function researchQuestion(idx) { setBusy(true, '調査中...'); try { const r = await fetch('/api/research/questions', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify((idx === null || idx === undefined) ? {} : {index:idx})}); const d = await r.json(); if (d.error) throw new Error(d.error); addMsg('sys', d.message); renderState(d.state, false); } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); } }

function handleChatImageSelect(files) {
  if (!files || !files.length) return;
  const f = files[0];
  const rd = new FileReader();
  rd.onload = () => {
    window.__pendingImageB64 = String(rd.result || '');
    document.getElementById('imgPreviewName').textContent = `📷 ${f.name}`;
    document.getElementById('imgPreviewBar').style.display = 'flex';
  };
  rd.readAsDataURL(f);
}
function clearAttachedImage() {
  window.__pendingImageB64 = '';
  const bar = document.getElementById('imgPreviewBar');
  if (bar) bar.style.display = 'none';
  const inp = document.getElementById('chatImgInput');
  if (inp) inp.value = '';
}
inputEl.addEventListener('paste', e => {
  const items = (e.clipboardData && e.clipboardData.items) || [];
  for (let i = 0; i < items.length; i++) {
    if (items[i].type && items[i].type.indexOf('image') === 0) {
      const f = items[i].getAsFile();
      if (f) handleChatImageSelect([f]);
    }
  }
});
function renderStagingModalBody(st) {
  const body = document.getElementById('stagingModalBody');
  const sub = document.getElementById('stagingModalSub');
  if (!body) return;
  const pendings = (st && st.pending_memories) || [];
  const cl = (st && st.clarity_lightness) || {};
  if (sub) sub.textContent = pendings.length > 0 ? (cl.grey_label || `未開封の仮置き(${pendings.length}件)`) : '机の端に未開封の仮置きはありません（整理済みです）';
  body.innerHTML = '';
  const undoCnt = Number((st && st.undo_pending_count) || 0);
  if (undoCnt > 0) {
    const ub = document.createElement('div');
    ub.className = 'undo-banner';
    const ut = document.createElement('span');
    ut.textContent = `直前に仮置きメモ ${undoCnt} 件を流しました`;
    const ubtn = document.createElement('button');
    ubtn.type = 'button';
    ubtn.className = 'sub';
    ubtn.style.cssText = 'padding:4px 10px;font-size:11.5px;';
    ubtn.textContent = '↩ 元に戻す';
    ubtn.onclick = () => undoRejectedPending(null);
    ub.appendChild(ut);
    ub.appendChild(ubtn);
    body.appendChild(ub);
  }
  if (pendings.length === 0) {
    const em = document.createElement('div');
    em.style.cssText = 'color:#8b97ad;text-align:center;padding:24px 8px;font-size:13px;';
    em.textContent = 'いま机の端に仮置きメモはありません。';
    body.appendChild(em);
    return;
  }
  pendings.forEach((p, idx) => {
    const da = p.dream_audit;
    const hasWarn = da && da.status && da.status !== 'seated_ok';
    const card = document.createElement('div');
    card.className = 'stg-card' + (hasWarn ? ' warn' : '');

    const titleEl = document.createElement('div');
    titleEl.className = 'stg-claim';
    titleEl.textContent = `${idx + 1}. ${p.claim || p.text || ''}`;
    card.appendChild(titleEl);

    if (da && da.label) {
      const aud = document.createElement('div');
      aud.className = 'stg-audit' + (hasWarn ? '' : ' ok');
      aud.textContent = `🌙 夢の検算（${da.label}）: ${da.note || ''}`;
      card.appendChild(aud);
    }

    const edRow = document.createElement('div');
    edRow.style.cssText = 'display:flex;gap:6px;width:100%;';
    const cdIn = document.createElement('input');
    cdIn.type = 'text';
    cdIn.value = p.condition || '';
    cdIn.placeholder = '成立条件・出典メモ';
    cdIn.style.cssText = 'flex:1;font-size:12px;padding:5px 8px;';
    const svBtn = document.createElement('button');
    svBtn.type = 'button';
    svBtn.className = 'mini-clear';
    svBtn.textContent = '条件保存';
    svBtn.onclick = () => savePendingInline(p.id, p.claim || p.text || '', cdIn.value);
    edRow.appendChild(cdIn);
    edRow.appendChild(svBtn);
    card.appendChild(edRow);

    const act = document.createElement('div');
    act.className = 'stg-actions';
    const okBtn = document.createElement('button');
    okBtn.type = 'button';
    okBtn.className = 'calm';
    okBtn.style.cssText = 'padding:5px 12px;font-size:12px;';
    okBtn.textContent = '✓ 確定して残す';
    okBtn.onclick = () => approvePending(p.id);
    const ngBtn = document.createElement('button');
    ngBtn.type = 'button';
    ngBtn.className = 'mini-del';
    ngBtn.style.cssText = 'padding:5px 11px;font-size:12px;';
    ngBtn.textContent = '× 流す';
    ngBtn.onclick = () => rejectPending(p.id);
    act.appendChild(okBtn);
    act.appendChild(ngBtn);
    card.appendChild(act);
    body.appendChild(card);
  });
}
function openStagingModal() {
  if (LAST_STATE) renderStagingModalBody(LAST_STATE);
  const m = document.getElementById('stagingModal');
  if (m) m.classList.add('open');
}
function closeStagingModal() {
  const m = document.getElementById('stagingModal');
  if (m) m.classList.remove('open');
}
function askAiAboutStaging() {
  closeStagingModal();
  inputEl.value = '机の端の未開封の仮置き、何が書いてあるか一緒に確認しよう。';
  inputEl.focus();
}
function addStagingActionCard(act) {
  if (!act || !act.kind) return;
  const wrap = document.createElement('div');
  wrap.className = 'inline-act-wrap';
  const card = document.createElement('div');
  card.className = 'inline-act-card';

  const hdr = document.createElement('div');
  hdr.className = 'inline-act-meta';
  hdr.textContent = act.summary || '机の端の仮置きメモ';
  card.appendChild(hdr);

  if (act.items && act.items.length > 0) {
    const listBox = document.createElement('div');
    listBox.style.cssText = 'font-size:11.5px;color:#cbd5e1;line-height:1.45;';
    listBox.textContent = act.items.map(it => `${it.num}. ${it.title}`).join(' / ');
    card.appendChild(listBox);
  }

  const row = document.createElement('div');
  row.className = 'inline-act-row';

  if (act.kind === 'inspect') {
    const openBtn = document.createElement('button');
    openBtn.type = 'button';
    openBtn.className = 'sub';
    openBtn.style.cssText = 'padding:5px 11px;font-size:11.5px;';
    openBtn.textContent = act.primary_label || '📝 仮置き一覧を開く';
    openBtn.onclick = () => openStagingModal();
    row.appendChild(openBtn);
  } else {
    const priBtn = document.createElement('button');
    priBtn.type = 'button';
    const isApprove = (act.kind === 'approve_all' || act.kind === 'approve_items');
    priBtn.className = isApprove ? 'calm' : 'mini-del';
    priBtn.style.cssText = 'padding:5px 12px;font-size:12px;';
    priBtn.textContent = act.primary_label || (isApprove ? '✓ 確定して残す' : '× 流す');
    priBtn.onclick = () => execInlineStagingAction(act, card);
    row.appendChild(priBtn);

    const pickBtn = document.createElement('button');
    pickBtn.type = 'button';
    pickBtn.className = 'sub';
    pickBtn.style.cssText = 'padding:5px 10px;font-size:11.5px;';
    pickBtn.textContent = '📝 個別に選ぶ';
    pickBtn.onclick = () => openStagingModal();
    row.appendChild(pickBtn);
  }

  const closeBtn = document.createElement('button');
  closeBtn.type = 'button';
  closeBtn.className = 'mini-clear';
  closeBtn.style.cssText = 'padding:4px 8px;font-size:11px;margin-left:auto;';
  closeBtn.textContent = '閉じる';
  closeBtn.onclick = () => wrap.remove();
  row.appendChild(closeBtn);

  card.appendChild(row);
  wrap.appendChild(card);
  logEl.appendChild(wrap);
  logEl.scrollTop = logEl.scrollHeight;
}

async function execInlineStagingAction(act, cardEl) {
  setBusy(true, '仮置きメモを整理中...');
  try {
    let url = '/api/memory/pending/reject';
    let body = {};
    if (act.kind === 'reject_all') {
      url = '/api/memory/pending/reject';
      body = {clear_all: true};
    } else if (act.kind === 'reject_items') {
      url = '/api/memory/pending/reject';
      body = {ids: act.ids || []};
    } else if (act.kind === 'approve_all') {
      url = '/api/memory/pending/approve';
      body = {approve_all: true};
    } else if (act.kind === 'approve_items') {
      url = '/api/memory/pending/approve';
      body = {ids: act.ids || []};
    }
    const r = await fetch(url, {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(body)});
    const d = await r.json();
    if (d.error) throw new Error(d.error);
    renderState(d.state, false);
    if (cardEl) {
      cardEl.className = 'inline-act-card done';
      cardEl.innerHTML = '';
      const row = document.createElement('div');
      row.className = 'inline-act-row';
      const msgSp = document.createElement('span');
      msgSp.textContent = '✓ ' + (d.message || '完了しました');
      row.appendChild(msgSp);
      if (d.can_undo) {
        const uBtn = document.createElement('button');
        uBtn.type = 'button';
        uBtn.className = 'sub';
        uBtn.style.cssText = 'padding:4px 10px;font-size:11.5px;margin-left:auto;';
        uBtn.textContent = '↩ 元に戻す';
        uBtn.onclick = () => undoRejectedPending(cardEl);
        row.appendChild(uBtn);
      }
      cardEl.appendChild(row);
    }
  } catch (e) {
    addMsg('sys', 'エラー: ' + e.message);
  } finally {
    setBusy(false, '待機中');
  }
}

function addConflictActionCard(act) {
  if (!act || act.kind !== 'memory_conflict') return;
  const wrap = document.createElement('div');
  wrap.className = 'inline-act-wrap';
  const card = document.createElement('div');
  card.className = 'inline-act-card';

  const hdr = document.createElement('div');
  hdr.className = 'inline-act-meta';
  hdr.textContent = `🔒 ${act.summary || '大切な記憶の食い違い確認'}`;
  card.appendChild(hdr);

  const pairBox = document.createElement('div');
  pairBox.style.cssText = 'font-size:11.5px;color:#cbd5e1;line-height:1.5;display:flex;flex-direction:column;gap:3px;';
  const oldRow = document.createElement('div');
  oldRow.textContent = `・[${act.old_date}] ${act.old_text}`;
  const newRow = document.createElement('div');
  newRow.textContent = `・[${act.new_date}] ${act.new_text}`;
  pairBox.appendChild(oldRow);
  pairBox.appendChild(newRow);
  card.appendChild(pairBox);

  const noteIn = document.createElement('input');
  noteIn.type = 'text';
  noteIn.value = act.suggested_note || '';
  noteIn.placeholder = '補足・解答メモ（任意：このまま記憶へ残せます）';
  noteIn.style.cssText = 'width:100%;font-size:11.5px;padding:5px 8px;';
  card.appendChild(noteIn);

  const row = document.createElement('div');
  row.className = 'inline-act-row';

  const mkBtn = (label, decision, cls) => {
    const b = document.createElement('button');
    b.type = 'button';
    b.className = cls;
    b.style.cssText = 'padding:5px 10px;font-size:11.5px;';
    b.textContent = label;
    b.onclick = () => execConflictResolution(act, decision, noteIn.value, card);
    return b;
  };
  row.appendChild(mkBtn('✓ 新しい方で更新（旧版は履歴へ）', 'supersede_old', act.recommended === 'supersede_old' ? 'calm' : 'sub'));
  row.appendChild(mkBtn('✓ 別物として両方残す', 'keep_both', act.recommended === 'keep_both' ? 'calm' : 'sub'));
  row.appendChild(mkBtn('✓ 古い方を残す', 'keep_old', act.recommended === 'keep_old' ? 'calm' : 'sub'));

  const closeBtn = document.createElement('button');
  closeBtn.type = 'button';
  closeBtn.className = 'mini-clear';
  closeBtn.style.cssText = 'padding:4px 8px;font-size:11px;margin-left:auto;';
  closeBtn.textContent = '保留';
  closeBtn.onclick = () => wrap.remove();
  row.appendChild(closeBtn);

  card.appendChild(row);
  wrap.appendChild(card);
  logEl.appendChild(wrap);
  logEl.scrollTop = logEl.scrollHeight;
}

async function execConflictResolution(act, decision, userNote, cardEl) {
  setBusy(true, '確認結果を記憶へ反映中...');
  try {
    const r = await fetch('/api/memory/conflict/resolve', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({
        old_id: act.old_id,
        new_id: act.new_id,
        decision,
        user_note: (userNote || '').trim(),
        user_confirmed: true
      })
    });
    const d = await r.json();
    if (d.error) throw new Error(d.error);
    renderState(d.state, false);
    if (cardEl) {
      cardEl.className = 'inline-act-card done';
      cardEl.innerHTML = `<div class="inline-act-row"><span>✓ ${d.message || '確定しました'}</span></div>`;
    }
  } catch (e) {
    addMsg('sys', 'エラー: ' + e.message);
  } finally {
    setBusy(false, '待機中');
  }
}

async function undoRejectedPending(cardEl) {
  setBusy(true, '仮置きメモを復元中...');
  try {
    const r = await fetch('/api/memory/pending/undo', {method:'POST', headers:{'Content-Type':'application/json'}, body:'{}'});
    const d = await r.json();
    if (d.error) throw new Error(d.error);
    renderState(d.state, false);
    if (cardEl) {
      cardEl.innerHTML = `<div class="inline-act-row"><span>↩ ${d.message || '元に戻しました'}</span></div>`;
    } else {
      addMsg('sys', '↩ ' + (d.message || '元に戻しました'));
    }
  } catch (e) {
    addMsg('sys', 'エラー: ' + e.message);
  } finally {
    setBusy(false, '待機中');
  }
}

document.addEventListener('keydown', e => { if (e.key === 'Escape') closeStagingModal(); });
inputEl.addEventListener('keydown', e => { if (e.ctrlKey && e.key === 'Enter') sendChat(); });
init();
</script>
</body>
</html>"""

class Handler(BaseHTTPRequestHandler):
    def send_json(self, obj, code=200):
        b = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        p = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)
        if p == "/":
            b = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)
        elif p == "/dev":
            if os.environ.get("ENABLE_DEV_CONSOLE", "1").strip() == "0":
                self.send_response(403)
                self.end_headers()
                return
            b = DEV_HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)
        elif p == "/api/state":
            with STATE_LOCK:
                snap = get_ui_state_payload(STATE)
            self.send_json(snap)
        elif p == "/api/dev/telemetry":
            lim = int((qs.get("limit") or ["80"])[0])
            rows, total_rows, fbytes = _read_gear_log_tail(lim)
            with STATE_LOCK:
                gov = ring0.ensure_governor_state(STATE)
                tel = {
                    "ok": True,
                    "engine_backend": ENGINE_BACKEND,
                    "parallel_slots": ENGINE_PARALLEL_SLOTS,
                    "sanctuary_active": SANCTUARY_ACTIVE,
                    "turn_counter": int(STATE.get("turn_counter", 0) or 0),
                    "exp_tag": str(STATE.get("dev_exp_tag", "") or ""),
                    "affection_mode": ring0.compute_affection_triad(STATE).get("mood_expr", "明晰×切磋(巡航)"),
                    "b1_phase": (STATE.get("min_b1_state") or {}).get("phase", "normal"),
                    "gov_summary": gov.get("last_summary", "巡航"),
                    "seen_chunks": len(STATE.get("seen_chunk_turns") or {}),
                    "fatigue": (STATE.get("ans") or {}).get("fatigue", 0.05),
                    "drift": (STATE.get("pivots") or {}).get("drift", DRIFT_HOME),
                    "clarity_lightness": ring0.compute_morning_clarity_and_lightness(STATE, load_long_term_memory()),
                    "mitsume_ear": bool(STATE.get("mitsume_ear_enabled", True)),
                    "append_only": bool(STATE.get("daytime_append_only", True)),
                    "ephemeral_sticky": bool(STATE.get("ephemeral_sticky_notes", False)),
                    "love_form": ring0.ensure_affection_state(STATE)["love_form"],
                    "floor": ring0.ensure_affection_state(STATE)["floor"],
                    "total_rows": total_rows,
                    "file_bytes": fbytes,
                    "rows": rows,
                }
            self.send_json(tel)
        elif p == "/api/dev/export":
            fmt = (qs.get("format") or ["jsonl"])[0].strip().lower()
            ts_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
            with STATE_LOCK:
                exp_tag = str(STATE.get("dev_exp_tag", "") or "")
                state_snap = get_ui_state_payload(STATE) if fmt == "bundle" else None
            exp_slug = re.sub(r"[^A-Za-z0-9_\-]", "_", exp_tag).strip("_")
            prefix = f"_{exp_slug}" if exp_slug else ""
            if fmt == "bundle":
                rows, total_rows, _ = _read_gear_log_tail(500)
                bundle = {
                    "exported_at": datetime.now().isoformat(timespec="seconds"),
                    "exp_tag": exp_tag,
                    "total_log_rows": total_rows,
                    "state_snapshot": state_snap,
                    "gear_log": rows,
                }
                raw_b = json.dumps(bundle, ensure_ascii=False, indent=2).encode("utf-8")
                fname = f"subtractive_os_bundle{prefix}_{ts_tag}.json"
                ctype = "application/json; charset=utf-8"
            else:
                raw_b = _GEAR_LOG_PATH.read_bytes() if _GEAR_LOG_PATH.is_file() else b""
                fname = f"gear_log{prefix}_{ts_tag}.jsonl"
                ctype = "application/x-ndjson; charset=utf-8"
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Disposition", f'attachment; filename="{fname}"')
            self.send_header("Content-Length", str(len(raw_b)))
            self.end_headers()
            self.wfile.write(raw_b)
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        try:
            ln = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(ln).decode("utf-8") if ln > 0 else "{}"
            body = json.loads(raw) if raw.strip() else {}
            if self.path == "/api/chat":
                self.send_json(handle_chat(body.get("message", ""), gear_override=body.get("gear", "auto"), image_base64=body.get("image_base64", "")))
                return
            if self.path == "/api/sleep_dream":
                self.send_json(handle_sleep_dream())
                return
            if self.path == "/api/research/questions":
                self.send_json(handle_research_question(index=body.get("index"), text=body.get("text")))
                return
            if self.path == "/api/gate/verify":
                self.send_json(verify_external_text_with_three_gates(
                    question_text=body.get("question", ""),
                    raw_text=body.get("text", ""),
                    title=body.get("title", "外部テキスト"),
                    source_kind=body.get("source_kind", "external"),
                    source_ref=body.get("source_ref", ""),
                    add_to_pending=bool(body.get("add_to_pending", True)),
                ))
                return
            with STATE_LOCK:
                self._dispatch_fast_post_locked(body)
        except urllib.error.HTTPError as e:
            self.send_json({"error": f"HTTP {e.code}: {e.read().decode('utf-8', errors='replace')[:300]}"}, 500)
        except Exception as e:
            self.send_json({"error": str(e)}, 500)

    def _dispatch_fast_post_locked(self, body):
        global _SESSION_EPOCH
        if self.path == "/api/history/clear":
            _SESSION_EPOCH += 1
            STATE["history"] = []
            STATE["photon_fold_idx"] = 0
            STATE["photon_folded_chunks"] = []
            STATE["photon_archived_chunks"] = []
            STATE["min_b1_state"] = {"topic_strikes": {}, "volatile_pin": "", "volatile_pin_ttl": 0, "last_topic_key": ""}
            STATE["session_evidence"] = []
            STATE["session_prefix_l0_l1"] = []
            STATE["session_l1_ids"] = []
            STATE["seen_chunk_turns"] = {}
            STATE["last_grey_count"] = 0
            STATE["last_staging_sig"] = ""
            STATE["staging_sync_event"] = ""
            STATE["pending_bookmark"] = None
            STATE["last_active_conflict"] = None
            STATE["pending_conflict_sync"] = ""
            STATE["unresolved_thorns"] = []
            ring0.reset_governor_runtime(STATE)
            ring0.reset_mood_edge_runtime(STATE, reset_mode_to_default=False)
            _, _sn_clr = ring0.ensure_speech_and_self_name_state(STATE)
            _sn_clr.update({"last_fired_turn": -99, "session_count": 0, "pending_cliff": "", "pending_reason": "", "last_note": "平常(透過モード)"})
            STATE["last_prompt_tokens"] = 0
            STATE["ans"] = {"fatigue": 0.05}
            if isinstance(STATE.get("pivots"), dict):
                STATE["pivots"]["drift"] = DRIFT_HOME
            if isinstance(STATE.get("last_meta"), dict):
                STATE["last_meta"].update({
                    "drift_note": f"平常({DRIFT_HOME:.2f})",
                    "saccade_summary": "資料未検索",
                    "drift_summary": "未照合の飛び出しなし",
                    "question_note": "待機中",
                    "gov_summary": "リセット完了(巡航)",
                })
            save_state(STATE)
            self.send_json({"ok": True, "cleared": True, "fatigue_reset": True, "governor_reset": True})
        elif self.path == "/api/docs/ingest":
            self.send_json(ingest_document(body.get("title", ""), body.get("text", ""), skip_references=bool(body.get("skip_references", True))))
        elif self.path == "/api/docs/ingest_pdf":
            self.send_json(ingest_pdf_document(filename=body.get("filename", "uploaded.pdf"), data_base64=body.get("data_base64", ""), title=body.get("title", ""), skip_references=bool(body.get("skip_references", True))))
        elif self.path == "/api/docs/delete":
            self.send_json(delete_document(doc_id=body.get("doc_id"), clear_all=bool(body.get("clear_all", False))))
        elif self.path == "/api/anchor/toggle":
            self.send_json(toggle_pinned_anchor(body.get("text", "")))
        elif self.path == "/api/memory/pending/approve":
            self.send_json(approve_pending_memory(
                pend_id=body.get("id"),
                index=body.get("index"),
                pend_ids=body.get("ids"),
                approve_all=bool(body.get("approve_all", False)),
            ))
        elif self.path == "/api/memory/pending/reject":
            self.send_json(reject_pending_memory(
                pend_id=body.get("id"),
                index=body.get("index"),
                clear_all=bool(body.get("clear_all", False)),
                pend_ids=body.get("ids"),
            ))
        elif self.path == "/api/memory/pending/undo":
            self.send_json(undo_last_rejected_pending())
        elif self.path == "/api/memory/pending/edit":
            self.send_json(edit_pending_memory(pend_id=body.get("id"), index=body.get("index"), text=body.get("text"), claim=body.get("claim"), condition=body.get("condition"), scope=body.get("scope"), domain=body.get("domain")))
        elif self.path == "/api/genesis/complete":
            _an = str(body.get("ai_name", "")).strip()[:24]
            _uc = str(body.get("user_call", "")).strip()[:20]
            _fp = str(body.get("ai_first_person", "")).strip()[:12] or _an or "わたし"
            _lf = ring0.normalize_love_form(body.get("love_form", body.get("floor", "愛着")), default="愛着")
            if not _an or not _uc:
                raise ValueError("名前と相手の呼び方を入力してください")
            STATE["identity"] = {"ai_first_person": _fp, "ai_name": _an, "user_call": _uc}
            ring0.ensure_speech_and_self_name_state(STATE)
            ring0.ensure_genesis_state(STATE).update({
                "completed": True, "ai_name": _an, "user_call": _uc, "ai_first_person": _fp,
                "love_form": _lf,
                "completed_at": datetime.now().isoformat(timespec="seconds"),
            })
            ring0.set_affection_mode(STATE, love_form=_lf)
            _SESSION_EPOCH += 1
            STATE["session_prefix_l0_l1"] = []
            STATE["seen_chunk_turns"] = {}
            save_state(STATE)
            _lf_lbl = ring0.LOVE_FLOOR_PROFILES[_lf]["ui_label"]
            self.send_json({
                "ok": True,
                "message": f"L0原点記憶を刻みました（名前:「{_an}」 / 相手:「{_uc}」 / 赤い床:「{_lf_lbl}」 / SYS:0文字モード）",
                "state": get_ui_state_payload(STATE),
            })
        elif self.path == "/api/mitsume/toggle":
            _en = bool(body.get("enabled", True))
            STATE["mitsume_ear_enabled"] = _en
            save_state(STATE)
            self.send_json({"ok": True, "message": f"耳の小脳（mitsume_ggml.dll）を {'ON' if _en else 'OFF'} に切り替えました", "state": get_ui_state_payload(STATE)})
        elif self.path == "/api/daytime_append/toggle":
            _en = bool(body.get("enabled", True))
            STATE["daytime_append_only"] = _en
            if not _en:
                STATE["seen_chunk_turns"] = {}
            save_state(STATE)
            self.send_json({"ok": True, "message": f"昼間無改ざん追記モードを {'ON' if _en else 'OFF'} に切り替えました", "state": get_ui_state_payload(STATE)})
        elif self.path == "/api/ephemeral_sticky/toggle":
            _en = bool(body.get("enabled", False))
            STATE["ephemeral_sticky_notes"] = _en
            if _en:
                STATE["seen_chunk_turns"] = {}
            save_state(STATE)
            self.send_json({"ok": True, "message": f"消える付箋レーンを {'ON（一時資料・しおりを履歴から蒸発）' if _en else 'OFF（Engine35向けKV優先）'} に切り替えました", "state": get_ui_state_payload(STATE)})
        elif self.path == "/api/speech_style/set":
            ring0.ensure_speech_and_self_name_state(STATE)
            save_state(STATE)
            self.send_json({"ok": True, "deprecated": True, "message": "口調基準は廃止されました（会話の自然な流れに委ねます）", "state": get_ui_state_payload(STATE)})
        elif self.path == "/api/floor/set":
            _req_lf = body.get("love_form", body.get("floor"))
            ring0.set_affection_mode(STATE, floor=_req_lf)
            if not STATE.get("history"):
                STATE["session_prefix_l0_l1"] = []
            save_state(STATE)
            _tri = ring0.compute_affection_triad(STATE)
            self.send_json({
                "ok": True,
                "message": f"赤い床の輪郭を「{_tri['floor_ui_label']}」へ更新しました（次回L0から反映）",
                "state": get_ui_state_payload(STATE),
            })
        elif self.path == "/api/affection/set":
            _aff_set = ring0.set_affection_mode(STATE, mode=body.get("mode"), floor=body.get("floor"), love_form=body.get("love_form"))
            if body.get("mode") is not None:
                _aff_set["manual_override_once"] = True
            save_state(STATE)
            _tri = ring0.compute_affection_triad(STATE)
            self.send_json({
                "ok": True,
                "message": f"思考軸を「{_tri['ui_label']}（{_tri['mood_expr']}）」へ切り替えました（赤い床「{_tri['love_form']}」不変・2極差分エッジ適用）",
                "state": get_ui_state_payload(STATE),
            })
        elif self.path == "/api/memory/conflict/resolve":
            self.send_json(resolve_memory_conflict(old_id=body.get("old_id"), new_id=body.get("new_id"), decision=body.get("decision"), user_note=body.get("user_note", ""), user_confirmed=bool(body.get("user_confirmed", False))))
        elif self.path == "/api/memory/delete":
            self.send_json(delete_long_term_memory(index=body.get("index"), text=body.get("text"), clear_all=bool(body.get("clear_all", False)), mem_id=body.get("id"), user_confirmed=bool(body.get("user_confirmed", True))))
        elif self.path == "/api/questions/delete":
            self.send_json(delete_question_item(index=body.get("index"), text=body.get("text"), clear_all=bool(body.get("clear_all", False))))
        elif self.path == "/api/dev/tag":
            STATE["dev_exp_tag"] = str(body.get("exp_tag", "") or "").strip()[:48]
            save_state(STATE)
            self.send_json({"ok": True, "exp_tag": STATE["dev_exp_tag"]})
        elif self.path == "/api/dev/clear_log":
            if _GEAR_LOG_PATH.is_file():
                _GEAR_LOG_PATH.write_text("", encoding="utf-8")
            self.send_json({"ok": True, "cleared": True})
        else:
            self.send_json({"error": "unknown"}, 404)

    def log_message(self, fmt, *args):
        pass


if __name__ == "__main__":
    be = detect_pdf_backend() or "未導入（pip install pypdf で有効化）"
    _sanc_lbl = f"聖域2枠分離(chat=slot{LLAMA_CHAT_SLOT}/bg=slot{LLAMA_BG_SLOT})" if (SANCTUARY_ACTIVE and ENGINE_BACKEND == "llama_cpp") else ("聖域2レーン並列" if SANCTUARY_ACTIVE else "単一枠直列")
    print(f"半感情AI 制御層（Ver.10.6 心理オノマトペ3軸 × u0配置KV95% × 2極フィードバック）を起動しました: http://127.0.0.1:{APP_PORT}")
    print(f"推論バックエンド: {ENGINE_BACKEND} ({LLAMA_URL}) / 並列:{ENGINE_PARALLEL_SLOTS} [{_sanc_lbl}] / CTX安全弁上限:{ENGINE_MAX_CTX}")
    print(f"PDF抽出エンジン: {be}")
    if MITSUME_EAR.available:
        print(f"耳の小脳(Mitsume): {MITSUME_EAR.status_note}")
    print("終了するときはこの画面を閉じてください。")
    class _ReusableHTTPServer(ThreadingHTTPServer):
        allow_reuse_address = True
    _httpd = _ReusableHTTPServer(("127.0.0.1", APP_PORT), Handler)
    def _open_startup_tabs():
        import time as _t
        webbrowser.open(f"http://127.0.0.1:{APP_PORT}/")
        if os.environ.get("OPEN_DEV_TAB", "0").strip() == "1" and os.environ.get("ENABLE_DEV_CONSOLE", "1").strip() != "0":
            _t.sleep(0.4)
            webbrowser.open(f"http://127.0.0.1:{APP_PORT}/dev")
    threading.Timer(0.4, _open_startup_tabs).start()
    _httpd.serve_forever()
