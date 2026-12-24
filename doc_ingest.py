"""Document parsing, PDF text extraction, and heading-aware chunking for Subtractive Cognitive OS."""

from collections import Counter
from datetime import datetime
import io
import os
import re
import shutil
import subprocess
import tempfile

import timeline_store as tstore

norm_nfkc = tstore.norm_nfkc
extract_entities = tstore.extract_entities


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


PAPER_LIMIT_HEADING_RE = re.compile(
    r"(?:limitations?|ablation|discussion|shortcoming|threats?\s+to\s+validity|future\s+work|broader\s+impact|ethical|限界|課題|制約|注意|考察|アブレーション)",
    re.IGNORECASE,
)


PAPER_DEF_HEADING_RE = re.compile(
    r"(?:abstract|introduction|method(?:ology)?|materials\s+and\s+methods|architecture|overview|setup|experimental\s+(?:setup|settings?)|implementation|use\s+case|概要|提案手法|実験条件|実験設定|構成)",
    re.IGNORECASE,
)


REFERENCES_HEADING_RE = re.compile(
    r"^(?:#{1,4}\s*)?(?:[0-9]+(?:\.[0-9]+)*[\.．\)）\s]+)?(?:references?|bibliography|works\s+cited|参考文献|引用文献)\s*$",
    re.IGNORECASE,
)


APPENDIX_HEADING_RE = re.compile(
    r"^(?:#{1,4}\s*)?(?:appendix(?:\s+[a-z0-9]+)?|supplementary(?:\s+material)?|付録|補足資料|[A-Z][\.．\s]+(?:appendix|additional|supplementary|ablation|proof|details))\b",
    re.IGNORECASE,
)


LISTING_START_RE = re.compile(r"^(?:Listing|Algorithm|Code)\s+\d+[\.\s:：]", re.IGNORECASE)


CAPTION_START_RE = re.compile(r"^(?:Fig(?:ure)?\.?|Table|Listing|Algorithm)\s+\d+[\.\s:：]", re.IGNORECASE)


PAGE_NOISE_RE = re.compile(
    r"^(?:(?:-\s*)?\d{1,4}(?:\s*-)?|\d{1,3}\s*/\s*\d{1,3}|https?://doi\.org/\S+)$",
    re.IGNORECASE,
)


TOC_HEADER_RE = re.compile(r"^(?:目次|もくじ|table\s+of\s+contents|contents)$", re.IGNORECASE)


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


def _looks_like_code_line(line):
    """Phase 2.1 課題①対策：コード例・コマンド・擬似コード行を見出し候補から確実に除外する"""
    s = norm_nfkc(line).strip()
    if not s:
        return False
    # 単独整数＋空白（ピリオド・閉じ括弧なし）で始まる行番号コード
    if re.match(r"^\d{1,3}\s+(?:[a-z_#\.‘’'\"\[\{\(]|end\s+(?:if|for|while)|for\s+|if\s+|return\s+|pip\s+|import\s+|from\s+)", s):
        return True
    # コンマ・ピリオド・省略記号始まりや、アンダースコア入り識別子を含むコード断片
    if s.startswith((",", "‘", "'", '"', "{", "}", "]")) or re.match(r"^\.\s*\.\s*\.", s):
        return True
    if s.startswith("#") and not re.match(r"^#{1,4}\s+\S+", s):
        return True
    if s.startswith("[") and not (re.match(r"^\[[^\]'\",=]{1,24}\]\s*$", s) and re.search(r"[ぁ-んァ-ヶ一-龥A-Za-z]", s)):
        return True
    if "_" in s and len(s) < 60 and not re.search(r"[ぁ-んァ-ヶ一-龥]", s):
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
        r"Example\s+usage|Use\s+case\s+\d+\s*[—\-–:]|"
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

    # 3回以上同じ内容で出現する短いランニングヘッダ行を自動検出して除去（論文PDFの各頁ヘッダ対策）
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
            if (not n_stripped.startswith("#")) and _is_heading_line(stripped, prev_blank=True, prev_ended_sentence=True, next_non_empty=next_non_empty):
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
        if re.match(r"^(?:RESEARCH\s+ARTICLE|OPEN\s+ACCESS|Author\s+Contributions)$", norm_nfkc(heading).strip(), re.IGNORECASE):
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
