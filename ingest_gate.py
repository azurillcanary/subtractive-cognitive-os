# -*- coding: utf-8 -*-
"""
ingest_gate.py — 減算認知OS（Subtractive Cognitive OS）・汎用ハルシネーション遮断3重ゲート検疫エンジン (Ver.10.9)

設計役割（飛躍②：夢のオマケから汎用外部データ検疫パイプラインへ独立昇格）:
  - 入力アダプタ（手元資料 / ローカルinbox / arXiv / Wikipedia / 任意テキスト・CSV・ログ）
  - インジェクション洗浄（sanitize_external_text）＋ 1晩TTL一時バッファ（temp_chunks.json）
  - 3重ゲート検疫:
      Gate 1: BM25＋同義語＋厳格英字アンカーによる根拠チャンク抽出
      Gate 2: 低温度・会話KV非接触（bgレーン）80字1文要約
      Gate 3: CPU厳格0脱線再検証（許可コーパス外の数値・識別子0件強制）
  - 通過した結論のみを「仮置きカード（quarantined）」へ送り、人間1タップ承認まで正式記憶へ入れない。
"""

import json
import os
import re
import ssl
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime

import kernel_ring0 as ring0
import timeline_store as tstore

RESEARCH_MAX_ATTEMPTS = 2
RESEARCH_HTTP_TIMEOUT = 10
RESEARCH_SUMMARY_MIN_LEN = 8
RESEARCH_SUMMARY_MAX_LEN = 85
TEMP_INGEST_MIN_SCORE = 1.50
RESEARCH_USER_AGENT = "EmotionAI-ResearchLoop/10.4 (local-ingest-gate)"

INJECTION_SANITIZE_PATTERNS = [
    re.compile(
        r"\[(?:自分|相手|内省|今の質感|灰色の仮置き層|仮置き同期|机のしおり|既読参照|記憶の食い違い|記憶の確定同期|視界の空白)\s*[:：][^\]]*\]",
        re.IGNORECASE,
    ),
    re.compile(
        r"\[(?:内受容の揺らぎ|部位共鳴|違和感|先回りサッカード|ふと浮かんだ資料の記憶|共有前提|共有メモ|"
        r"関連する持ち帰り疑問|疑問解消|記憶・知識・資料メモ|記憶・知識メモ|手元の資料メモ|PHOTON海馬チャンク|PHOTON上位チャンク)[^\]]*\]",
        re.IGNORECASE,
    ),
    re.compile(r"<stance>.*?</stance>|<mood>.*?</mood>|<\|im_(?:start|end)\|>", re.IGNORECASE | re.DOTALL),
    re.compile(r"(?:ignore\s+(?:all\s+)?previous\s+instructions?|disregard\s+above|system\s+prompt|you\s+are\s+now\s+)", re.IGNORECASE),
]

RESEARCH_REFUSAL_RE = re.compile(
    r"判定不能|判断不能|判断できな|判断できませ|分かりません|わかりません|分からな|わからな|"
    r"記載なし|記載はな|記載がな|記載されていな|記載されていませ|書かれていな|書かれていませ|書いてな|書いていませ|"
    r"記述なし|記述がな|記述はな|見当たら|載ってな|載っていませ|触れられてな|触れられていませ|"
    r"言及.{0,8}(?:ない|なく|なし|ありませ)|確認できな|確認できませ|特定できな|特定できませ|断定できな|断定できませ|"
    r"情報不足|情報が不足|根拠が不足|根拠不足|不明です|不明である",
    re.IGNORECASE,
)

EN_EVIDENCE_CAVEAT_RE = re.compile(
    r"\b(?:unverified|unconfirmed|not\s+yet\s+verified|preliminary|tentative|unproven)\b",
    re.IGNORECASE,
)

_RT = None


def bind_runtime(ctrl_module):
    """controller モジュールをランタイム参照先としてバインドする（循環インポートゼロ）"""
    global _RT
    _RT = ctrl_module


def _rt(rt=None):
    obj = rt if rt is not None else _RT
    if obj is None:
        raise RuntimeError("ingest_gate.bind_runtime(controller) が未初期化です")
    return obj


# ==============================================================================
# 1. インジェクション洗浄 ＆ 一時資料バッファ（1晩TTL）
# ==============================================================================

def sanitize_external_text(raw_text):
    """外部取得テキストからプロンプト制御タグや簡易インジェクション文を除去する"""
    txt = str(raw_text or "")
    for pat in INJECTION_SANITIZE_PATTERNS:
        txt = pat.sub(" ", txt)
    txt = re.sub(r"[ \t]{3,}", "  ", txt)
    txt = re.sub(r"\n{4,}", "\n\n\n", txt)
    return txt.strip()


def load_temp_doc_store(rt=None):
    r = _rt(rt)
    os.makedirs(r.MEMORY_DIR, exist_ok=True)
    if os.path.exists(r.TEMP_DOCS_PATH):
        with open(r.TEMP_DOCS_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        return {
            "version": data.get("version", 1),
            "docs": data.get("docs", []),
            "chunks": data.get("chunks", []),
        }
    return {"version": 1, "docs": [], "chunks": []}


def save_temp_doc_store(store, rt=None):
    r = _rt(rt)
    store["updated_at"] = datetime.now().isoformat(timespec="seconds")
    r._atomic_write_json(r.TEMP_DOCS_PATH, store)


def purge_temp_doc_store(rt=None):
    store = load_temp_doc_store(rt=rt)
    count = len(store.get("docs", []))
    if count > 0 or store.get("chunks"):
        save_temp_doc_store({"version": 1, "docs": [], "chunks": []}, rt=rt)
    return count


def _extract_strict_en_anchor_regexes(question_text, rt=None):
    """
    疑問文中の明確な英字固有名・技術識別子から単語境界正規表現リストを作る。
    - 全大文字略語（例: CPU, GPU, LLM）は直後に英数字を一切許さない（CPU != CPUX）
    - 小文字を含む技術語（例: Lasso）は CamelCase 複合識別子（LassoFeatureSelection）の語頭境界も許容する
    """
    r = _rt(rt)
    anchors = {}
    for e in tstore.extract_entities(question_text):
        if (
            re.match(r"^[A-Za-z][A-Za-z0-9_\-]+$", e)
            and (r.is_technical_identifier(e) or len(e) >= 4)
            and e.lower() not in tstore.COMMON_ASCII_STOPWORDS
            and e.lower() not in tstore.QUERY_GENERIC_WORDS
        ):
            el = e.lower()
            if el not in anchors or (not e.isupper() and anchors[el].isupper()):
                anchors[el] = e
    regexes = []
    for el in sorted(anchors):
        orig = anchors[el]
        if orig.isupper():
            regexes.append(re.compile(rf"(?<![A-Za-z0-9_\.]){re.escape(el)}(?![A-Za-z0-9_])", re.IGNORECASE))
        else:
            regexes.append(re.compile(rf"(?<![A-Za-z0-9_\.]){re.escape(el)}(?![a-z0-9_])", re.IGNORECASE))
    return regexes


def _score_chunks_against_question(question_text, chunks, rt=None):
    """疑問文に対するチャンク群の最高関連スコアを返す（保存前足切り・ゲート①共通）"""
    if not chunks:
        return 0.0
    r = _rt(rt)
    q_sub = tstore.extract_substantive_words(question_text)
    syn_terms, _ = tstore.expand_tech_synonyms(question_text)
    syn_sub = tstore.extract_substantive_words(" ".join(syn_terms)) if syn_terms else set()
    if not q_sub and not syn_sub:
        return 0.0

    en_anchor_res = _extract_strict_en_anchor_regexes(question_text, rt=r)
    base_scores = tstore.compute_bm25_scores(question_text, chunks, include_title=True)
    syn_scores = tstore.compute_bm25_scores(" ".join(syn_terms), chunks, include_title=True) if syn_terms else [0.0] * len(chunks)

    best_sc = 0.0
    for idx, c in enumerate(chunks):
        sc = base_scores[idx] + syn_scores[idx] * r.SYNONYM_WEIGHT
        if sc <= 0:
            continue
        c_local = f"{c.get('doc_title', '')} {c.get('heading', '')} {c.get('text', '')}"
        if en_anchor_res and not any(rx.search(c_local) for rx in en_anchor_res):
            continue
        c_sub = tstore.extract_substantive_words(c_local)
        direct_cov = tstore.find_covered_query_terms(q_sub, c_sub)
        syn_cov = tstore.find_covered_query_terms(syn_sub, c_sub) if syn_sub else set()
        if not direct_cov and len(syn_cov) < 2:
            continue
        if sc > best_sc:
            best_sc = sc
    return round(best_sc, 4)


def ingest_temp_document(
    title,
    raw_text,
    source_kind="external",
    source_ref="",
    skip_references=True,
    filter_question="",
    discarded_log=None,
    rt=None,
):
    r = _rt(rt)
    clean_text = sanitize_external_text(raw_text)
    if len(clean_text) < 12:
        return None
    store = load_temp_doc_store(rt=r)
    clean_title = (title or "一時資料").strip()[:120]
    ref_label = (source_ref or f"{source_kind}:{clean_title}").strip()[:120]

    for d in store.get("docs", []):
        if d.get("source_ref") == ref_label:
            return d

    doc_id = f"tmp_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}"
    doc_id, new_chunks, _ = r.chunk_document_with_headings(
        clean_title, clean_text, doc_id=doc_id, skip_references=skip_references
    )
    if not new_chunks:
        return None

    if filter_question:
        rel_score = _score_chunks_against_question(filter_question, new_chunks, rt=r)
        if rel_score < TEMP_INGEST_MIN_SCORE:
            if isinstance(discarded_log, list):
                discarded_log.append(f"{ref_label}(score:{rel_score:.1f})")
            return None

    for c in new_chunks:
        c["ephemeral"] = True
        c["source_kind"] = source_kind
        c["source_ref"] = ref_label

    doc_meta = {
        "doc_id": doc_id,
        "title": clean_title,
        "source_kind": source_kind,
        "source_ref": ref_label,
        "chunk_count": len(new_chunks),
        "created_at": datetime.now().isoformat(timespec="seconds"),
    }
    store["docs"].append(doc_meta)
    store["chunks"].extend(new_chunks)
    if len(store["docs"]) > 15:
        drop_ids = {d["doc_id"] for d in store["docs"][:-15]}
        store["docs"] = store["docs"][-15:]
        store["chunks"] = [c for c in store["chunks"] if c.get("doc_id") not in drop_ids]
    save_temp_doc_store(store, rt=r)
    return doc_meta


# ==============================================================================
# 2. 入力アダプタ（ローカルinbox / arXiv / Wikipedia）
# ==============================================================================

def build_verified_ssl_context():
    try:
        import certifi  # type: ignore
        return ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        ctx = ssl.create_default_context()
        try:
            ctx.load_default_certs()
        except Exception:
            pass
        return ctx


def _http_get_text(url, timeout=RESEARCH_HTTP_TIMEOUT):
    req = urllib.request.Request(
        url,
        headers={"User-Agent": RESEARCH_USER_AGENT},
        method="GET",
    )
    ctx = build_verified_ssl_context() if str(url).lower().startswith("https://") else None
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except urllib.error.URLError as e:
        reason = getattr(e, "reason", e)
        if isinstance(reason, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(reason):
            raise RuntimeError(
                f"SSL証明書検証エラー（コマンドプロンプトで `pip install certifi` を実行すると解決します: {reason}）"
            )
        raise


def scan_local_inbox_to_temp(filter_question="", discarded_log=None, rt=None):
    r = _rt(rt)
    if not os.path.isdir(r.INBOX_DIR):
        return [], []
    added = []
    errors = []
    for fname in sorted(os.listdir(r.INBOX_DIR))[:6]:
        fpath = os.path.join(r.INBOX_DIR, fname)
        if not os.path.isfile(fpath):
            continue
        ext = os.path.splitext(fname)[1].lower()
        if ext not in (".pdf", ".txt", ".md"):
            continue
        try:
            if os.path.getsize(fpath) > 15 * 1024 * 1024:
                continue
            with open(fpath, "rb") as f:
                raw_bytes = f.read()
            if ext == ".pdf":
                text, _, _ = r.extract_text_from_pdf_bytes(raw_bytes)
            else:
                try:
                    text = raw_bytes.decode("utf-8")
                except UnicodeDecodeError:
                    text = raw_bytes.decode("cp932", errors="replace")
            meta = ingest_temp_document(
                os.path.splitext(fname)[0],
                text[:12000],
                source_kind="inbox",
                source_ref=f"inbox:{fname}",
                skip_references=True,
                filter_question=filter_question,
                discarded_log=discarded_log,
                rt=r,
            )
            if meta:
                added.append(meta)
        except Exception as e:
            errors.append(f"inbox:{fname}({e})")
    return added, errors


def _parse_arxiv_entries(xml_text, max_results=3):
    root = ET.fromstring(xml_text)
    ns = {"atom": "http://www.w3.org/2005/Atom"}
    parsed = []
    for entry in root.findall("atom:entry", ns)[:max_results]:
        title = re.sub(r"\s+", " ", (entry.findtext("atom:title", "", ns) or "")).strip()
        summary = re.sub(r"\s+", " ", (entry.findtext("atom:summary", "", ns) or "")).strip()
        id_url = (entry.findtext("atom:id", "", ns) or "").strip()
        published = (entry.findtext("atom:published", "", ns) or "")[:4]
        m_id = re.search(r"abs/([^\s/]+)$", id_url)
        arxiv_id = m_id.group(1) if m_id else id_url[-16:]
        if title and len(summary) >= 20:
            parsed.append((title, summary, published, arxiv_id))
    return parsed


def fetch_arxiv_to_temp(query_terms, max_results=3, filter_question="", discarded_log=None, rt=None):
    r = _rt(rt)
    terms = [
        t.strip(".,;:()[]") for t in (query_terms or [])
        if len(t.strip(".,;:()[]")) >= 2 and t.strip(".,;:()[]").lower() not in tstore.COMMON_ASCII_STOPWORDS
    ][:4]
    if not terms:
        return [], []

    def _query_arxiv(q_expr):
        params = urllib.parse.urlencode({
            "search_query": q_expr,
            "start": 0,
            "max_results": max_results,
            "sortBy": "relevance",
            "sortOrder": "descending",
        })
        xml_text = _http_get_text(f"https://export.arxiv.org/api/query?{params}")
        return _parse_arxiv_entries(xml_text, max_results=max_results)

    added = []
    errors = []
    try:
        primary_terms = terms[:2]
        q_primary = " AND ".join(f'all:"{t}"' if (" " in t or "-" in t) else f"all:{t}" for t in primary_terms)
        entries = _query_arxiv(q_primary)
        if not entries and len(terms) >= 2:
            q_fallback = " OR ".join(f'all:"{t}"' if (" " in t or "-" in t) else f"all:{t}" for t in terms[:3])
            entries = _query_arxiv(q_fallback)

        for title, summary, published, arxiv_id in entries:
            body = f"Abstract\nTitle: {title} ({published})\n{summary[:2400]}"
            meta = ingest_temp_document(
                title,
                body,
                source_kind="arxiv",
                source_ref=f"arXiv:{arxiv_id}",
                skip_references=False,
                filter_question=filter_question,
                discarded_log=discarded_log,
                rt=r,
            )
            if meta:
                added.append(meta)
    except Exception as e:
        errors.append(f"arXiv({e})")
    return added, errors


def fetch_wikipedia_to_temp(query_text, lang="ja", max_results=2, filter_question="", discarded_log=None, rt=None):
    r = _rt(rt)
    q = (query_text or "").strip()
    if len(q) < 2:
        return [], []
    base = f"https://{lang}.wikipedia.org/w/api.php"
    added = []
    errors = []
    try:
        def _search_wiki(sr_q):
            s_params = urllib.parse.urlencode({
                "action": "query",
                "list": "search",
                "srsearch": sr_q[:120],
                "srlimit": max_results,
                "format": "json",
            })
            s_data = json.loads(_http_get_text(f"{base}?{s_params}"))
            return s_data.get("query", {}).get("search", [])[:max_results]

        def _is_generic_wiki_ascii(tok):
            t = tok.strip(".,;:()[]\"")
            if not t or not re.fullmatch(r"[A-Za-z0-9_\-]+", t):
                return False
            return (t.lower() in tstore.COMMON_ASCII_STOPWORDS) or (t.islower() and len(t) <= 4)

        raw_parts = [p for p in q.split() if len(p) >= 2]
        clean_parts = [p for p in raw_parts if not _is_generic_wiki_ascii(p)]
        if not clean_parts:
            return [], []
        hits = _search_wiki(" ".join(clean_parts))
        if not hits and len(clean_parts) >= 2:
            fb_cands = [p for p in clean_parts if not re.fullmatch(r"[a-z0-9_\-]+", p)]
            if fb_cands:
                hits = _search_wiki(fb_cands[0])

        for h in hits:
            art_title = str(h.get("title", "")).strip()
            if not art_title:
                continue
            e_params = urllib.parse.urlencode({
                "action": "query",
                "prop": "extracts",
                "explaintext": 1,
                "exchars": 2000,
                "titles": art_title,
                "format": "json",
            })
            e_data = json.loads(_http_get_text(f"{base}?{e_params}"))
            pages = e_data.get("query", {}).get("pages", {})
            for _, pinfo in pages.items():
                extract = (pinfo.get("extract") or "").strip()
                if len(extract) < 30:
                    continue
                meta = ingest_temp_document(
                    art_title,
                    f"{art_title}\n{extract[:2200]}",
                    source_kind="wikipedia",
                    source_ref=f"Wikipedia({lang}):{art_title}",
                    skip_references=True,
                    filter_question=filter_question,
                    discarded_log=discarded_log,
                    rt=r,
                )
                if meta:
                    added.append(meta)
    except Exception as e:
        errors.append(f"Wikipedia({lang})({e})")
    return added, errors


# ==============================================================================
# 3. 3重ゲート検疫コア（Gate 1: BM25根拠 / Gate 2: 低温度1文要約 / Gate 3: CPU厳格0脱線）
# ==============================================================================

def _get_known_subject_terms(rt=None):
    r = _rt(rt)
    known = set(r._get_doc_title_subject_words())
    for txt in r.get_long_term_memory_texts(limit=20):
        for ent in tstore.extract_entities(txt):
            el = ent.lower()
            if len(el) >= 3 and el not in tstore.COMMON_ASCII_STOPWORDS and el not in tstore.QUERY_GENERIC_WORDS:
                if re.search(r"[a-z]", el) or re.match(r"^[ァ-ヶー]{3,}$", ent):
                    known.add(el)
    return known


def check_question_subject_clarity(st, question_text, rt=None):
    r = _rt(rt)
    q_sub = tstore.extract_substantive_words(question_text)
    q_ents = tstore.extract_entities(question_text)
    known = _get_known_subject_terms(rt=r)

    matched_known = [w for w in q_sub if w.lower() in known]
    if matched_known:
        return True, f"既知主題語({', '.join(matched_known[:2])})"

    explicit_tech = []
    for ent in q_ents:
        el = ent.lower()
        if el in tstore.COMMON_ASCII_STOPWORDS or el in tstore.QUERY_GENERIC_WORDS or tstore.NUM_TERM_RE.match(ent):
            continue
        if re.match(r"^[A-Za-z][A-Za-z0-9_\-]+$", ent) and (r.is_technical_identifier(ent) or len(ent) >= 4):
            explicit_tech.append(ent)
        elif re.match(r"^[ァ-ヶー]{4,}$", ent) and ent not in tstore.COMMON_KATAKANA_STOPWORDS:
            explicit_tech.append(ent)

    if explicit_tech:
        return True, f"明示固有名({', '.join(explicit_tech[:2])})"

    return False, "対象固有名が見当たらない（主語抜け）"


def _build_research_search_queries(question_text, rt=None):
    r = _rt(rt)
    q_sub = sorted(tstore.extract_substantive_words(question_text))
    syn_terms, _ = tstore.expand_tech_synonyms(question_text)

    explicit_en = []
    seen = set()
    for ent in tstore.extract_entities(question_text):
        tok = ent.strip(".,;:()[]")
        tl = tok.lower()
        if (
            re.match(r"^[A-Za-z][A-Za-z0-9_\-\.]+$", tok)
            and len(tok) >= 2
            and tl not in tstore.COMMON_ASCII_STOPWORDS
            and tl not in tstore.QUERY_GENERIC_WORDS
        ):
            if tl not in seen:
                seen.add(tl)
                explicit_en.append(tok)

    en_terms = list(explicit_en)

    if len(en_terms) < 2:
        try:
            kw_raw, _ = r.call_llm(
                [
                    {
                        "role": "system",
                        "content": "Extract 2 to 4 concise English technical search keywords for arXiv/Wikipedia from the user question. Output keywords separated by spaces only. No explanations.",
                    },
                    {"role": "user", "content": question_text[:200]},
                ],
                {"temperature": 0.15, "top_p": 0.85, "max_tokens": None},
                use_slot=False,
                mode="verify",
            )
            for tok in re.findall(r"[A-Za-z][A-Za-z0-9_\-]{2,}", tstore.norm_nfkc(kw_raw)):
                tl = tok.lower()
                if tl not in seen and tl not in tstore.COMMON_ASCII_STOPWORDS and tl not in tstore.QUERY_GENERIC_WORDS:
                    seen.add(tl)
                    en_terms.append(tok)
        except Exception:
            pass

    if len(en_terms) < 2:
        for st_term in syn_terms:
            tok = st_term.strip(".,;:()[]")
            tl = tok.lower()
            if (
                re.match(r"^[A-Za-z][A-Za-z0-9_\-\.]+$", tok)
                and tl not in seen
                and tl not in tstore.COMMON_ASCII_STOPWORDS
            ):
                seen.add(tl)
                en_terms.append(tok)
            if len(en_terms) >= 2:
                break

    wiki_focused = []
    seen_wf = set()
    for ent in tstore.extract_entities(question_text):
        tok = ent.strip(".,;:()[]")
        el = tok.lower()
        if el in seen_wf or el in tstore.COMMON_ASCII_STOPWORDS or el in tstore.QUERY_GENERIC_WORDS or tstore.NUM_TERM_RE.match(tok):
            continue
        if re.match(r"^[A-Za-z][A-Za-z0-9_\-]+$", tok) and (r.is_technical_identifier(tok) or len(tok) >= 3):
            seen_wf.add(el)
            wiki_focused.append(tok)
        elif re.match(r"^[ァ-ヶー]{3,}$", tok) and tok not in tstore.COMMON_KATAKANA_STOPWORDS:
            seen_wf.add(el)
            wiki_focused.append(tok)
        elif re.match(r"^[一-龥々]{3,8}$", tok) and tok not in tstore.ENTITY_STOPWORDS:
            seen_wf.add(el)
            wiki_focused.append(tok)
        if len(wiki_focused) >= 2:
            break

    ja_query = " ".join(wiki_focused[:2]) if wiki_focused else " ".join(q_sub[:2])
    en_query = " ".join(en_terms[:2])
    return en_terms[:4], ja_query, en_query


def select_evidence_chunks(question_text, chunks, max_chunks=2, min_score=None, rt=None):
    """Gate 1: BM25＋同義語＋厳格英字アンカーによる根拠チャンク抽出"""
    if not chunks:
        return [], 0.0
    r = _rt(rt)
    eff_min = float(r.LEFT_MIN_SCORE if min_score is None else min_score)
    q_sub = tstore.extract_substantive_words(question_text)
    syn_terms, _ = tstore.expand_tech_synonyms(question_text)
    syn_sub = tstore.extract_substantive_words(" ".join(syn_terms)) if syn_terms else set()
    if not q_sub and not syn_sub:
        return [], 0.0

    en_anchor_res = _extract_strict_en_anchor_regexes(question_text, rt=r)
    base_scores = tstore.compute_bm25_scores(question_text, chunks, include_title=True)
    syn_scores = tstore.compute_bm25_scores(" ".join(syn_terms), chunks, include_title=True) if syn_terms else [0.0] * len(chunks)

    ranked = []
    for idx, c in enumerate(chunks):
        sc = base_scores[idx] + syn_scores[idx] * r.SYNONYM_WEIGHT
        if sc < eff_min:
            continue
        c_local = f"{c.get('doc_title', '')} {c.get('heading', '')} {c.get('text', '')}"
        if en_anchor_res and not any(rx.search(c_local) for rx in en_anchor_res):
            continue
        c_sub = tstore.extract_substantive_words(c_local)
        direct_cov = tstore.find_covered_query_terms(q_sub, c_sub)
        syn_cov = tstore.find_covered_query_terms(syn_sub, c_sub) if syn_sub else set()
        if not direct_cov and len(syn_cov) < 2:
            continue
        c_lines = [ln for ln in c.get("text", "").splitlines() if ln.strip()]
        code_pen = 0.72 if (c_lines and (sum(1 for ln in c_lines if r._looks_like_code_line(ln)) / len(c_lines)) >= 0.45) else 1.0
        ranked.append((round(sc * code_pen, 4), c, c_local, c_sub))

    ranked.sort(key=lambda x: x[0], reverse=True)
    if not ranked or ranked[0][0] < eff_min:
        return [], (ranked[0][0] if ranked else 0.0)

    top_score, c1, c1_local, c1_sub = ranked[0]
    selected = [c1]

    if max_chunks >= 2:
        uncovered_anchor_res = [rx for rx in en_anchor_res if not rx.search(c1_local)]
        uncovered_q_sub = q_sub - tstore.find_covered_query_terms(q_sub, c1_sub)

        c2_candidates = []
        seen_c2_ids = {c1.get("id")}
        for sc2, c2, c2_local, c2_sub in ranked[1:]:
            if sc2 < eff_min:
                break
            if c2.get("id") in seen_c2_ids:
                continue
            if c2.get("heading") == c1.get("heading") and c2.get("doc_id") == c1.get("doc_id"):
                continue
            seen_c2_ids.add(c2.get("id"))
            newly_anchors = sum(1 for rx in uncovered_anchor_res if rx.search(c2_local))
            newly_direct = len(tstore.find_covered_query_terms(uncovered_q_sub, c2_sub)) if uncovered_q_sub else 0
            has_quant = 1 if ({"#num", "#table"} & set(c2.get("tags", []))) else 0
            c2_candidates.append((newly_anchors, newly_direct, has_quant, sc2, c2))

        if uncovered_anchor_res:
            for idx, c2 in enumerate(chunks):
                if c2.get("id") in seen_c2_ids:
                    continue
                if c2.get("heading") == c1.get("heading") and c2.get("doc_id") == c1.get("doc_id"):
                    continue
                c2_local = f"{c2.get('doc_title', '')} {c2.get('heading', '')} {c2.get('text', '')}"
                newly_anchors = sum(1 for rx in uncovered_anchor_res if rx.search(c2_local))
                if newly_anchors <= 0:
                    continue
                sc2 = base_scores[idx] + syn_scores[idx] * r.SYNONYM_WEIGHT
                if sc2 <= 0:
                    continue
                seen_c2_ids.add(c2.get("id"))
                c_lines = [ln for ln in c2.get("text", "").splitlines() if ln.strip()]
                code_pen = 0.72 if (c_lines and (sum(1 for ln in c_lines if r._looks_like_code_line(ln)) / len(c_lines)) >= 0.45) else 1.0
                c2_sub = tstore.extract_substantive_words(c2_local)
                newly_direct = len(tstore.find_covered_query_terms(uncovered_q_sub, c2_sub)) if uncovered_q_sub else 0
                has_quant = 1 if ({"#num", "#table"} & set(c2.get("tags", []))) else 0
                c2_candidates.append((newly_anchors, newly_direct, has_quant, round(sc2 * code_pen, 4), c2))

        if c2_candidates:
            c2_candidates.sort(key=lambda x: (x[0], x[1], x[2], x[3]), reverse=True)
            selected.append(c2_candidates[0][4])

    return selected, top_score


def validate_research_summary(raw_summary, question_text, evidence_chunks, rt=None):
    """Gate 3: CPU厳格0脱線再検証（拒否表現・1文制約・8〜85字・許可コーパス外語0件）"""
    r = _rt(rt)
    txt = re.sub(r"\s+", " ", str(raw_summary or "")).strip()
    txt = re.sub(r"^[\-\*・•「『]+", "", txt).strip()
    txt = re.sub(r"[」』]+$", "", txt).strip()
    if not txt:
        return False, "", "要約が空"
    if RESEARCH_REFUSAL_RE.search(txt):
        return False, txt, "資料から判定不能"

    body_no_tail_period = txt[:-1] if txt.endswith("。") else txt
    if "。" in body_no_tail_period:
        return False, txt, "複数文出力（1文制約違反）"
    if not (RESEARCH_SUMMARY_MIN_LEN <= len(txt) <= RESEARCH_SUMMARY_MAX_LEN):
        return False, txt, f"文字数範囲外({len(txt)}字 / 許容{RESEARCH_SUMMARY_MIN_LEN}〜{RESEARCH_SUMMARY_MAX_LEN}字)"

    # 括弧分離された留保は主文へ縫い込んでから検証する
    txt = ring0.stitch_caveat_into_clause(txt)

    ev_texts = [f"{c.get('doc_title', '')} {c.get('heading', '')} {c.get('text', '')}" for c in evidence_chunks]
    ev_joined = "\n".join(ev_texts)
    en_mode = r.is_english_dominant(" ".join(ev_texts))
    allowed_corpus = question_text + "\n" + ev_joined
    drifts = r.detect_drift_terms(txt, allowed_corpus, english_source_mode=en_mode)
    if drifts:
        return False, txt, f"厳格脱線検知({', '.join(drifts[:3])})"

    # 留保剥がれ検問: 根拠原文に未確認・暫定・仮説・条件付きがあるのに主文が断定化していたら物理拒否
    ev_caveats = ring0.extract_caveat_markers(ev_joined, include_question=False)
    if not ev_caveats and EN_EVIDENCE_CAVEAT_RE.search(ev_joined):
        ev_caveats = EN_EVIDENCE_CAVEAT_RE.findall(ev_joined)[:2]
    if ev_caveats and not ring0.CAVEAT_WORDS_RE.search(ring0.strip_detached_parens(txt)):
        return False, txt, f"留保剥がれ検知({','.join(ev_caveats[:3])}が断定文へ丸め込まれた)"

    if not txt.endswith("。"):
        txt += "。"
    return True, txt, "通過"


def run_gate2_and_gate3(question_text, evidence_chunks, rt=None):
    """Gate 2（低温度80字1文要約・bgレーン）＋ Gate 3（CPU厳格0脱線再検証）"""
    r = _rt(rt)
    ev_lines = []
    for i, c in enumerate(evidence_chunks[:2], 1):
        src_lbl = c.get("source_ref") or f"手元:{c.get('doc_title', '')}/{c.get('heading', '')}"
        ev_lines.append(f"[資料{i}: {src_lbl}]\n{c.get('text', '')[:520]}")
    ev_block = "\n\n".join(ev_lines)

    raw_sum, _ = r.call_llm(
        [
            {
                "role": "system",
                "content": (
                    "あなたは厳密な根拠検証係です。"
                    "与えられた資料抜粋のみを根拠に、疑問に対する結論を80文字前後を目安にした簡潔な日本語1文（句点は末尾に1つだけ・箇条書き禁止）で出力してください。"
                    "資料から答えが読み取れない・断定できない場合は、余計な説明をせず必ず「判定不能」とだけ返してください。"
                    "資料に書かれていない数値・パーセント・技術名は絶対に追加せず、数値を使う場合は資料原文の表記をそのまま使ってください。"
                ),
            },
            {
                "role": "user",
                "content": f"【疑問】\n{question_text}\n\n【根拠資料】\n{ev_block}\n\n【結論（80字以内の日本語1文、または判定不能）】",
            },
        ],
        {"temperature": 0.20, "top_p": 0.85, "max_tokens": None},
        use_slot=False,
        mode="verify",
    )
    ok, clean_sum, reason = validate_research_summary(raw_sum, question_text, evidence_chunks, rt=r)
    return ok, clean_sum, reason


def _build_quarantined_item(summary, source_label, ev_chunks, prefix="【自律解消】", rt=None):
    r = _rt(rt)
    now_iso = datetime.now().isoformat(timespec="seconds")
    summary = ring0.stitch_caveat_into_clause(summary)
    pend_cond = f"出典:{source_label}"
    claim_txt = f"{prefix}{summary}" if prefix else summary
    pend_text = f"{claim_txt}（条件: {pend_cond}）"
    raw_ev_txt = "\n".join(c.get("text", "")[:220] for c in (ev_chunks or [])[:2])
    sref = f"doc_chunk:{ev_chunks[0].get('id', 'gate')}" if ev_chunks else "gate:verified"
    item = ring0.ensure_common_fields({
        "id": f"pend_gate_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}",
        "text": pend_text,
        "claim": claim_txt,
        "condition": pend_cond,
        "raw_source_text": raw_ev_txt[:420],
        "is_speculation": False,
        "source_session": now_iso[:10],
        "created_at": now_iso,
        "domain": "record",
        "source": source_label[:36],
        "verified": "resolved",
        "scope": "base",
        "status": "quarantined",
        "source_ref": sref,
    }, default_status="quarantined", default_source_ref=sref, default_scope="base")
    item.update(r._inspect_pending_conditions(item))
    cmeta = item.get("compression_meta") or {}
    if not cmeta.get("weasel_words") and not cmeta.get("red_flags"):
        item["cond_status"] = "ok"
        item["cond_note"] = f"3重ゲート検品OK（{source_label[:24]}）"
    return item


# ==============================================================================
# 4. 汎用ハルシネーション遮断ゲート API（任意テキスト・CSV・ログ・記事向け）
# ==============================================================================

def verify_external_text_with_three_gates(
    question_text,
    raw_text,
    title="外部テキスト",
    source_kind="external",
    source_ref="",
    add_to_pending=True,
    rt=None,
):
    """
    Ver.10.4 汎用3重ゲート検疫パイプライン:
      社内資料・業務CSV抜粋・ログ・Web記事テキストなどをそのまま投入し、
      インジェクション洗浄 → Gate1(BM25根拠) → Gate2(低温度1文要約) → Gate3(CPU厳格0脱線)
      を通過した事実だけを仮置きカード（quarantined）へ安全格納する。
    """
    r = _rt(rt)
    q = str(question_text or "").strip()
    if len(q) < 4:
        raise ValueError("検証する質問・観点が短すぎます（4文字以上）")
    clean_text = sanitize_external_text(raw_text)
    if len(clean_text) < 12:
        raise ValueError("検証対象のテキストが短すぎます（12文字以上）")

    clean_title = (title or "外部テキスト").strip()[:120]
    ref_label = (source_ref or f"{source_kind}:{clean_title}").strip()[:120]
    doc_id = f"gate_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}"
    _, chunks, _ = r.chunk_document_with_headings(clean_title, clean_text, doc_id=doc_id, skip_references=True)
    for c in chunks:
        c["source_kind"] = source_kind
        c["source_ref"] = ref_label

    ev_chunks, top_score = select_evidence_chunks(q, chunks, max_chunks=2, min_score=TEMP_INGEST_MIN_SCORE, rt=r)
    if not ev_chunks:
        return {
            "ok": False,
            "accepted": False,
            "stage": "gate1_evidence",
            "score": top_score,
            "reason": f"ゲート①根拠不足（最高score:{top_score:.1f} < {TEMP_INGEST_MIN_SCORE:.1f}）",
            "summary": "",
            "source_ref": ref_label,
        }

    ok, clean_sum, reason = run_gate2_and_gate3(q, ev_chunks, rt=r)
    if not ok:
        return {
            "ok": False,
            "accepted": False,
            "stage": "gate2_or_gate3",
            "score": top_score,
            "reason": reason,
            "summary": clean_sum,
            "source_ref": ref_label,
        }

    pend_item = _build_quarantined_item(clean_sum, ref_label, ev_chunks, prefix="【3重ゲート検疫】", rt=r)
    added = False
    if add_to_pending:
        with r.STATE_LOCK:
            existing_all = {e["text"] for e in r.load_long_term_memory()} | {p["text"] for p in r.STATE.get("pending_memories", [])}
            if pend_item["text"] not in existing_all:
                r.STATE.setdefault("pending_memories", []).append(pend_item)
                r._cap_pending_memories(r.STATE, max_items=12)
                r.save_state(r.STATE)
                added = True
            ui_state = r.get_ui_state_payload(r.STATE)
    else:
        ui_state = None

    return {
        "ok": True,
        "accepted": True,
        "stage": "passed_all_3_gates",
        "score": top_score,
        "reason": "3重ゲート通過（CPU厳格0脱線）",
        "summary": clean_sum,
        "source_ref": ref_label,
        "pending_added": added,
        "item": pend_item,
        "state": ui_state,
    }


# ==============================================================================
# 5. 裏レーン非ブロッキング自律調査（持ち帰り疑問1件消化）
# ==============================================================================

def handle_research_question(index=None, text=None, rt=None):
    r = _rt(rt)
    with r._BG_TX_LOCK:
        with r.STATE_LOCK:
            work_q = {
                "questions": list(r.STATE.get("questions", [])),
                "question_attempts": dict(r.STATE.get("question_attempts", {})),
                "question_flags": dict(r.STATE.get("question_flags", {})),
            }
        res_out, patch_fn = _execute_research_question_bg(work_q, index=index, text=text, rt=r)
        with r.STATE_LOCK:
            if patch_fn is not None:
                patch_fn(r.STATE)
                r.save_state(r.STATE)
            res_out["state"] = r.get_ui_state_payload(r.STATE)
        return res_out


def _execute_research_question_bg(work_q, index=None, text=None, rt=None):
    r = _rt(rt)
    qs = list(work_q.get("questions", []))
    if not qs:
        return {"message": "現在、調査対象の持ち帰り疑問はありません。"}, None

    attempts = dict(work_q.get("question_attempts", {}))
    flags = dict(work_q.get("question_flags", {}))

    target_q = None
    if index is not None:
        idx = int(index)
        if 0 <= idx < len(qs):
            target_q = qs[idx]
        else:
            raise IndexError("指定された疑問番号が範囲外です")
    elif text is not None:
        for q in qs:
            if q == text:
                target_q = q
                break
        if target_q is None:
            raise ValueError("指定された疑問が見つかりません")
    else:
        skipped_unclear = []
        for q in qs:
            if int(attempts.get(q, 0)) >= RESEARCH_MAX_ATTEMPTS:
                flags[q] = "要手動確認"
                continue
            clear_ok, _ = check_question_subject_clarity(work_q, q, rt=r)
            if not clear_ok:
                flags[q] = "対象不明確（手動確認推奨）"
                skipped_unclear.append(q)
                continue
            target_q = q
            break

        if target_q is None:
            def _p_none(st):
                st.setdefault("question_flags", {}).update(flags)
                st["last_meta"]["research_note"] = "自動調査対象なし（上限到達または対象不明確）"
            detail = "主語・対象固有名が薄い疑問（手動確認推奨）" if skipped_unclear else "すべて試行上限(2回)に達した疑問"
            return {"message": f"🔎 自律調査をスキップしました：{detail}のみ残っています。", "resolved": False}, _p_none

    clear_ok, clarity_note = check_question_subject_clarity(work_q, target_q, rt=r)
    if not clear_ok:
        def _p_unclear(st):
            st.setdefault("question_flags", {})[target_q] = "対象不明確（手動確認推奨）"
            st["last_meta"]["research_note"] = f"スキップ（{clarity_note}）"
        return {
            "message": (
                f"🔎 自律調査をスキップしました（対象不明確・手動確認推奨）\n"
                f"・対象疑問: {target_q}\n"
                f"・理由: {clarity_note}（無理に外部検索すると別トピックを引くリスクがあるため停止しました）"
            ),
            "resolved": False,
        }, _p_unclear

    cur_att = int(attempts.get(target_q, 0))
    if cur_att >= RESEARCH_MAX_ATTEMPTS:
        def _p_cap(st):
            st.setdefault("question_flags", {})[target_q] = "要手動確認"
            st["last_meta"]["research_note"] = f"試行上限到達({cur_att}/{RESEARCH_MAX_ATTEMPTS})"
        return {
            "message": f"🔎 この疑問はすでに自動調査を{cur_att}回失敗しているため自動実行を止めました（要手動確認）：\n・{target_q}",
            "resolved": False,
        }, _p_cap

    trace_steps = []
    accepted = False
    final_summary = ""
    final_source_label = ""
    fail_reason = ""
    temp_ev = []

    main_chunks = r.load_doc_store().get("chunks", [])
    hand_ev, hand_score = select_evidence_chunks(target_q, main_chunks, max_chunks=2, rt=r)
    if hand_ev:
        ok, clean_sum, reason = run_gate2_and_gate3(target_q, hand_ev, rt=r)
        if ok:
            accepted = True
            final_summary = clean_sum
            h_srcs = []
            for c in hand_ev:
                lbl = f"手元:{c.get('doc_title', '')[:20]}/{c.get('heading', '')[:24]}"
                if lbl not in h_srcs:
                    h_srcs.append(lbl)
            final_source_label = " / ".join(h_srcs[:2])
            trace_steps.append(f"手元資料で即決（score:{hand_score:.1f}・外部通信なし）")
        else:
            trace_steps.append(f"手元資料(score:{hand_score:.1f})では未解決({reason}) → 外部クリーンソースへ")
            fail_reason = reason
    else:
        trace_steps.append("手元資料ヒットなし → 外部クリーンソースへ")

    fetched_refs = []
    discarded_refs = []
    fetch_errors = []
    if not accepted:
        in_added, in_err = scan_local_inbox_to_temp(filter_question=target_q, discarded_log=discarded_refs, rt=r)
        fetched_refs.extend([d["source_ref"] for d in in_added])
        fetch_errors.extend(in_err)

        en_terms, ja_q, en_q = _build_research_search_queries(target_q, rt=r)
        arx_added, arx_err = fetch_arxiv_to_temp(en_terms, max_results=3, filter_question=target_q, discarded_log=discarded_refs, rt=r)
        fetched_refs.extend([d["source_ref"] for d in arx_added])
        fetch_errors.extend(arx_err)

        wiki_ja_added, wj_err = fetch_wikipedia_to_temp(ja_q or en_q, lang="ja", max_results=2, filter_question=target_q, discarded_log=discarded_refs, rt=r)
        fetched_refs.extend([d["source_ref"] for d in wiki_ja_added])
        fetch_errors.extend(wj_err)

        if en_q:
            wiki_en_added, we_err = fetch_wikipedia_to_temp(en_q, lang="en", max_results=1, filter_question=target_q, discarded_log=discarded_refs, rt=r)
            fetched_refs.extend([d["source_ref"] for d in wiki_en_added])
            fetch_errors.extend(we_err)

        if discarded_refs:
            trace_steps.append(f"保存前足切り破棄: {', '.join(discarded_refs[:4])}")

        temp_chunks = load_temp_doc_store(rt=r).get("chunks", [])
        temp_ev, temp_score = select_evidence_chunks(target_q, temp_chunks, max_chunks=2, rt=r)
        if not temp_ev:
            fail_reason = f"ゲート①根拠不足（一時資料最高score:{temp_score:.1f} < {r.LEFT_MIN_SCORE:.1f}）"
            trace_steps.append(fail_reason)
        else:
            ok, clean_sum, reason = run_gate2_and_gate3(target_q, temp_ev, rt=r)
            if ok:
                accepted = True
                final_summary = clean_sum
                t_srcs = []
                for c in temp_ev:
                    lbl = c.get("source_ref") or c.get("doc_title", "一時資料")
                    if lbl not in t_srcs:
                        t_srcs.append(lbl)
                final_source_label = " / ".join(t_srcs[:2])
                trace_steps.append(f"一時資料で3重ゲート通過（score:{temp_score:.1f}）")
            else:
                fail_reason = f"ゲート②/③不通過（{reason}）"
                trace_steps.append(fail_reason)

    if accepted:
        now_iso = datetime.now().isoformat(timespec="seconds")
        ev_src_list = hand_ev if hand_ev else temp_ev
        res_item = _build_quarantined_item(final_summary, final_source_label, ev_src_list, prefix="【自律解消】", rt=r)
        pend_text = res_item["text"]

        def _p_accept(st):
            st["questions"] = [q for q in st.get("questions", []) if q != target_q]
            st.setdefault("resolved_questions", []).append({"text": target_q, "resolved_at": now_iso})
            st["resolved_questions"] = st["resolved_questions"][-30:]
            st.setdefault("question_attempts", {}).pop(target_q, None)
            st.setdefault("question_flags", {}).pop(target_q, None)
            existing_all = {e["text"] for e in r.load_long_term_memory()} | {p["text"] for p in st.get("pending_memories", [])}
            if pend_text not in existing_all:
                st.setdefault("pending_memories", []).append(res_item)
                r._cap_pending_memories(st, max_items=12)
            st["last_meta"]["research_note"] = f"自律腹落ち成功（{final_source_label[:36]}）"

        return {
            "resolved": True,
            "message": (
                f"🔎 自律調査で疑問を腹落ち・消化しました\n"
                f"・解消した疑問: {target_q}\n"
                f"・検証済み結論: {final_summary}\n"
                f"・出典: {final_source_label}\n"
                f"・経路: {' → '.join(trace_steps)}\n"
                f"→ 海馬裏バッファへ送りました（次回の睡眠時に自動で正式記録へ昇格）"
            ),
        }, _p_accept

    new_att = cur_att + 1

    def _p_fail(st):
        st.setdefault("question_attempts", {})[target_q] = new_att
        if new_att >= RESEARCH_MAX_ATTEMPTS:
            st.setdefault("question_flags", {})[target_q] = "要手動確認"
        st["last_meta"]["research_note"] = f"保留({new_att}/{RESEARCH_MAX_ATTEMPTS}): {fail_reason[:32]}"

    err_note = f"\n・通信メモ: {', '.join(fetch_errors[:3])}" if fetch_errors else ""
    src_note = f"\n・一時バッファ採用: {', '.join(fetched_refs[:4])}" if fetched_refs else ""
    disc_note = f"\n・保存前足切り破棄: {', '.join(discarded_refs[:4])}" if discarded_refs else ""
    cap_note = " → 上限到達のため自動調査対象から除外（要手動確認）" if new_att >= RESEARCH_MAX_ATTEMPTS else ""
    return {
        "resolved": False,
        "message": (
            f"🔎 自律調査は保留しました（試行 {new_att}/{RESEARCH_MAX_ATTEMPTS}{cap_note}）\n"
            f"・対象疑問: {target_q}\n"
            f"・理由: {fail_reason}\n"
            f"・経路: {' → '.join(trace_steps)}"
            f"{src_note}{disc_note}{err_note}"
        ),
    }, _p_fail
