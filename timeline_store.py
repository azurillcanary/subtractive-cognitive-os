# -*- coding: utf-8 -*-
"""
timeline_store.py — 減算認知OS（Subtractive Cognitive OS）・統合タイムライン・ストア (Ver.10.9)

設計原則:
  1. 記憶・知識・検証済み資料事実の3分割（memory / knowledge / record）を撤廃し、
     「1本の統合タイムライン（Unified Timeline）」で保存・鮮度調停・BM25検索を一本化する。
  2. 「どこから来たか（source: 対話 / 一般原理 / 参照資料 / 自律解消 / 論文名）」は
     検索を分断する壁ではなく、純粋な出典メタ情報（provenance）として保持する。
  3. ストレージと検索は1本に統合しつつ、プロンプト送出時のKV境界だけは厳格な2層分離
     （L0/L1凍結プレフィックス ＋ 既読ポインタ付き動的検索窓）を維持する。
  4. 既存の memory/long_term_memory.json / state.json とは100%後方互換を保つ。
"""

import math
import re
import threading
import unicodedata
from collections import Counter
from datetime import datetime

import kernel_ring0 as ring0

# ==============================================================================
# 1. 共通テキスト正規化・同義語クラスタ・プリキャッシュBM25転置インデックス
# ==============================================================================

TECH_SYNONYM_CLUSTERS = [
    {
        "name": "推論速度・レイテンシ",
        "triggers": ["推論速度", "生成速度", "高速化", "スループット", "レイテンシ", "応答速度", "遅延", "throughput", "latency", "speedup", "tokens/s", "tps", "inference speed"],
        "terms": ["throughput", "latency", "speedup", "tokens/s", "tps", "推論速度", "高速化", "スループット", "レイテンシ"],
    },
    {
        "name": "計算コスト・計算量",
        "triggers": ["計算コスト", "計算量", "演算量", "計算負荷", "flops", "compute", "computational cost", "overhead", "complexity"],
        "terms": ["flops", "compute", "overhead", "complexity", "計算コスト", "計算量", "計算負荷"],
    },
    {
        "name": "省メモリ・KVキャッシュ",
        "triggers": ["省メモリ", "メモリ使用量", "メモリ消費", "メモリ削減", "kvキャッシュ", "キャッシュ確保量", "vram", "memory footprint", "memory usage", "kv cache", "memory reduction"],
        "terms": ["kv", "cache", "vram", "memory", "footprint", "メモリ", "キャッシュ", "省メモリ"],
    },
    {
        "name": "精度評価・ベンチマーク",
        "triggers": ["精度評価", "品質劣化", "ベンチマーク", "パープレキシティ", "推論精度", "評価指標", "f1スコア", "perplexity", "ppl", "accuracy", "benchmark", "evaluation", "f1_score", "f1 score"],
        "terms": ["perplexity", "ppl", "accuracy", "benchmark", "evaluation", "f1", "matthews", "BACC", "ベンチマーク", "精度"],
    },
    {
        "name": "長文脈・コンテキスト長",
        "triggers": ["長文脈", "長文読解", "コンテキスト長", "トークン長", "長距離依存", "long context", "context length", "sequence length", "long-range"],
        "terms": ["context", "sequence", "length", "long-context", "長文", "コンテキスト長", "トークン"],
    },
    {
        "name": "量子化・モデル圧縮",
        "triggers": ["量子化", "モデル圧縮", "軽量化", "蒸留", "プルーニング", "quantization", "gguf", "fp16", "int4", "int8", "distillation", "pruning", "compression"],
        "terms": ["quantization", "gguf", "int4", "int8", "distillation", "pruning", "compression", "量子化", "圧縮", "軽量化"],
    },
    {
        "name": "学習データ・訓練設定",
        "triggers": ["学習データ", "訓練データ", "事前学習", "ファインチューニング", "ハイパーパラメータ", "pretraining", "fine-tuning", "training data", "dataset", "corpus", "hyperparameter"],
        "terms": ["pretraining", "training", "dataset", "corpus", "fine-tuning", "hyperparameter", "Hyperpipe", "学習データ", "訓練"],
    },
    {
        "name": "データリーク・交差検証",
        "triggers": ["データリーク", "情報漏洩", "交差検証", "過学習", "data leakage", "leakage", "cross-validation", "nested cv", "use_test_set", "overfitting"],
        "terms": ["leakage", "nested", "cross-validation", "use_test_set", "over-fitting", "unbiased", "データリーク", "交差検証"],
    },
    {
        "name": "特徴量選択・不均衡対策",
        "triggers": ["特徴量選択", "クラス不均衡", "不均衡データ", "feature selection", "lasso", "lassofeatureselection", "class imbalance", "class balancing", "smote"],
        "terms": ["LassoFeatureSelection", "Lasso", "feature", "selection", "imbalance", "balancing", "SMOTE", "ImbalancedDataTransformer"],
    },
    {
        "name": "ディープラーニング・大規模データ",
        "triggers": ["ディープラーニング", "深層学習", "大規模データ", "ニューラルネットワーク", "deep learning", "neural networks", "massive amounts of data", "complex"],
        "terms": ["neural", "networks", "deep", "complex", "cumbersome", "massive", "resources", "Registry", "wrapper"],
    },
    {
        "name": "注意機構・階層走査",
        "triggers": ["注意機構", "アテンション", "階層構造", "垂直走査", "多解像度", "エンコーダ", "デコーダ", "attention", "hierarchical", "multi-resolution", "encoder", "decoder", "transformer"],
        "terms": ["attention", "hierarchical", "multi-resolution", "encoder", "decoder", "transformer", "階層", "アテンション"],
    },
    {
        "name": "消費電力・省エネ",
        "triggers": ["消費電力", "省エネ", "電力削減", "電気代", "ワット", "エネルギー効率", "power consumption", "energy efficiency", "watt", "joule"],
        "terms": ["power", "energy", "watt", "efficiency", "消費電力", "省エネ", "ワット"],
    },
    {
        "name": "アブレーション・制約分析",
        "triggers": ["アブレーション", "要因分解", "技術的制約", "適用限界", "安全性評価", "ablation", "limitation", "trade-off", "safety evaluation", "bottleneck"],
        "terms": ["ablation", "limitation", "constraint", "trade-off", "bottleneck", "cumbersome", "アブレーション", "限界", "制約"],
    },
]


NUM_TERM_RE = re.compile(r"^\d+(?:\.\d+)?(?:\s*(?:倍|%|ms|秒|GB|MB|kW|V|M|B|K|件|割|tokens|トークン|x))?$", re.IGNORECASE)

ENTITY_STOPWORDS = {
    "こと", "もの", "ため", "これ", "それ", "あれ", "ここ", "そこ", "よう", "など",
    "場合", "方法", "結果", "状態", "内容", "部分", "全体", "現在", "最初", "最後",
    "以上", "以下", "必要", "可能", "確認", "検証", "説明", "記載", "使用", "利用",
    "実行", "処理", "問題", "課題", "理由", "前提", "条件", "構造", "仕組み", "定義",
    "本手法", "従来手法", "提案手法", "ユーザー", "システム", "テキスト", "データ",
}

QUERY_GENERIC_WORDS = ENTITY_STOPWORDS | {
    "話題", "記事", "資料", "論文", "今回", "さっき", "結局", "具体的", "具体", "比較",
    "感じ", "気持ち", "気分", "意味", "程度", "質問", "話", "本当", "実際",
    "一般的", "普通", "通常", "基本", "基本的", "簡単", "詳細", "内容",
    "メリット", "デメリット", "限界", "注意点", "注意", "工夫", "違い", "特徴", "効果",
    "教えて", "どう", "変わった", "どんな", "手間", "全部", "自動", "最適化", "強み", "開発時間",
    "ベンチマーク", "優位性", "差異", "導入", "精度変化", "数値目標", "al.", "et", "al",
    "ターン", "会話", "テスト", "連続", "調子", "後半", "後半戦", "前半", "ラスト", "完走",
    "感想", "一言", "軽快", "返事", "準備", "開始", "季節", "最近", "気分", "休憩",
}

ABSTRACT_FOLLOWUP_RE = re.compile(
    r"これ|それ|あれ|この|その|結局|つまり|具体的|詳しく|もっと|仕組み|工夫|違い|変わ|"
    r"どうな|なぜ|どうして|メリット|デメリット|限界|課題|注意点|他には|ほかには|要するに"
)

COMMON_KATAKANA_STOPWORDS = {
    "ユーザー", "システム", "パラメータ", "パラメーター", "ブレーキ", "シーソー", "メッセージ", "パターン", "バランス",
    "アプローチ", "ポイント", "スピード", "パフォーマンス", "リソース", "ハードウェア", "コンテキスト",
    "アーキテクチャ", "スムーズ", "マルチタスク", "テキスト", "データ", "テスト", "モデル", "サイズ",
    "レベル", "ケース", "イメージ", "スタイル", "ステップ", "チェック", "トーン", "モード", "ベース",
    "ターゲット", "メリット", "デメリット", "コスト", "リスク", "プロセス", "タスク", "メモリ",
    "コード", "ファイル", "ツール", "バージョン", "プロトタイプ", "デフォルト", "レスポンス",
    "ルール", "ボトルネック", "エネルギー", "リラックス", "ペース", "アイデア", "ヒント", "テーマ",
    "ストーリー", "フィードバック", "サポート", "シンプル", "クリア", "タイミング", "ギャップ",
    "ニュアンス", "フォーカス", "シフト", "サイクル", "ループ", "フレーズ", "ワード", "トーク",
    "チャット", "カフェ", "コーヒー", "ランチ", "メニュー", "ストレス", "リフレッシュ", "クオリティ",
    "ソフトウェア", "メカニズム", "ロジック", "フレームワーク", "モジュール", "コンポーネント",
    "スペック", "シーン", "リズム", "ワークフロー", "ブースト", "アクセス", "キャッシュ", "スループット",
    "パイプライン", "アルゴリズム", "データセット", "テストセット", "メトリクス", "クラス",
    "オーバーフィッティング", "ネスト", "リアル", "マシン", "クリーニング", "スケール", "バラバラ",
    "プロジェクト", "モチーフ", "ランダムフォレスト",
}

# Phase 2.1：英語一般語ストップリスト大幅拡充（右枠共通語誤結合＆慣用句の罪悪感誤上昇防止）
COMMON_ASCII_STOPWORDS = {
    "ok", "ai", "ui", "kv", "cpu", "gpu", "llm", "pdf", "json", "vs", "phase", "vram", "ram", "os", "pc",
    "to", "of", "in", "is", "on", "at", "by", "as", "or", "an", "be", "we", "it", "no", "so", "up", "do", "if",
    "he", "me", "my", "us", "am", "et", "al", "eq", "pp", "ed", "vol", "fig", "sec", "out", "in",
    "the", "and", "for", "with", "that", "this", "from", "are", "was", "were", "have", "has", "had", "not",
    "but", "can", "will", "may", "all", "one", "two", "three", "four", "more", "most", "than", "also", "into",
    "such", "our", "its", "their", "they", "them", "then", "these", "those", "there", "where", "which", "while",
    "when", "what", "who", "how", "why", "both", "each", "even", "only", "over", "same", "some", "very", "well",
    "used", "use", "using", "via", "per", "show", "shown", "shows", "table", "figure", "section", "paper", "work",
    "results", "result", "method", "methods", "model", "models", "data", "however", "although", "remain", "remains",
    "under", "between", "during", "within", "without", "across", "about", "after", "before", "since", "through",
    "called", "learning", "best", "test", "set", "sets", "specific", "training", "trained", "train", "pipeline",
    "pipelines", "element", "elements", "listing", "example", "examples", "following", "based", "high", "low",
    "level", "rapid", "machine", "development", "software", "values", "value", "true", "false", "none", "line",
    "lines", "code", "step", "steps", "different", "several", "various", "other", "others", "new", "final",
    "first", "second", "third", "last", "next", "given", "found", "make", "made", "allow", "allows", "allowed",
    "provide", "provides", "provided", "simple", "easy", "easily", "number", "amount", "case", "cases", "context",
    "problem", "problems", "approach", "approaches", "system", "framework", "process", "procedure", "workflow",
    "performance", "metrics", "metric", "score", "scores", "algorithm", "algorithms", "user", "users", "custom",
    "garbage", "real", "good", "better", "worse", "large", "small", "many", "much", "order", "part", "time",
    "way", "ways", "need", "needs", "requires", "required", "important", "importantly", "note", "notes", "see",
    "here", "thus", "therefore", "further", "furthermore", "addition", "finally", "general", "generally", "still",
    "could", "would", "should", "might", "must", "does", "did", "done", "being", "been", "become", "becomes", "combination", "combinations",
    "fold", "folds", "layer", "layers", "split", "splits", "loop", "loops", "node", "nodes", "loss",
    "weight", "weights", "scale", "scaling", "batch", "state", "states", "feature", "features", "inner", "outer",
    "threshold", "thresholds", "cache", "gate", "mask", "head", "block", "chunk", "chunks", "slot", "slots", "pipe", "bound", "bounds",
}


_CPU_CACHE_LOCK = threading.Lock()
_ENTITIES_CACHE = {}
_SUB_WORDS_CACHE = {}
_TEXT_TF_CACHE = {}
_BM25_CORPUS_CACHE = {}


def norm_nfkc(text):
    return unicodedata.normalize("NFKC", str(text or ""))


def clear_bm25_cache():
    with _CPU_CACHE_LOCK:
        _BM25_CORPUS_CACHE.clear()


def _text_cache_key(text):
    s = str(text or "")
    n = len(s)
    if n <= 96:
        return (n, s)
    return (n, hash(s), s[:32], s[-32:])


def extract_entities(text):
    k = _text_cache_key(text)
    cached = _ENTITIES_CACHE.get(k)
    if cached is not None:
        return list(cached)
    nt = norm_nfkc(text)
    found = []
    for m in re.findall(r"[A-Za-z][A-Za-z0-9_\-\.]{1,}|[0-9]+(?:\.[0-9]+)?(?:%|倍|ms|GB|MB|kW|V|M|B|K|x)?", nt):
        tok = m.strip("._-")
        if len(tok) >= 2 and tok.lower() not in COMMON_ASCII_STOPWORDS:
            found.append(tok)
    for m in re.findall(r"[ァ-ヶー]{2,}", nt):
        found.append(m)
    for m in re.findall(r"[一-龥々]{2,8}", nt):
        if m not in ENTITY_STOPWORDS:
            found.append(m)
    dedup = []
    seen = set()
    for item in found:
        key = item.lower()
        if key not in seen and item not in ENTITY_STOPWORDS:
            seen.add(key)
            dedup.append(item)
    res = tuple(dedup)
    with _CPU_CACHE_LOCK:
        if len(_ENTITIES_CACHE) >= 4096:
            _ENTITIES_CACHE.clear()
        _ENTITIES_CACHE[k] = res
    return list(res)


def tokenize_ja(text):
    low = norm_nfkc(text).lower()
    chunks = re.findall(r"[a-z0-9][a-z0-9_\-\.%:/]*|[ァ-ヶー]{2,}|[一-龥々]{2,}", low)
    tokens = [f"w:{c}" for c in chunks if len(c) >= 2]
    compact = re.sub(r"[\s、。,\.\(\)（）「」『』【】\[\]:：;；!！?？\-\|/]+", "", low)
    for i in range(len(compact) - 1):
        bg = compact[i : i + 2]
        tokens.append(f"b:{bg}")
    return tokens


def _get_text_tf(text):
    k = _text_cache_key(text)
    cached = _TEXT_TF_CACHE.get(k)
    if cached is not None:
        return cached
    toks = tokenize_ja(text)
    val = (len(toks), Counter(toks))
    with _CPU_CACHE_LOCK:
        if len(_TEXT_TF_CACHE) >= 4096:
            _TEXT_TF_CACHE.clear()
        _TEXT_TF_CACHE[k] = val
    return val


def extract_substantive_words(text):
    k = _text_cache_key(text)
    cached = _SUB_WORDS_CACHE.get(k)
    if cached is not None:
        return set(cached)
    _, tf_map = _get_text_tf(text)
    words = set()
    for t in tf_map.keys():
        if not t.startswith("w:"):
            continue
        w = t[2:]
        if re.fullmatch(r"\d+(?:\.\d+)*", w) or re.fullmatch(r"\d+(?:つ目|個目|回目|番目|ターン|ターン目)", w):
            continue
        if w not in QUERY_GENERIC_WORDS and w not in COMMON_ASCII_STOPWORDS and len(w) >= 2:
            words.add(w)
    res = frozenset(words)
    with _CPU_CACHE_LOCK:
        if len(_SUB_WORDS_CACHE) >= 4096:
            _SUB_WORDS_CACHE.clear()
        _SUB_WORDS_CACHE[k] = res
    return set(res)


def has_substantive_overlap(q_sub, c_sub):
    if q_sub & c_sub:
        return True
    for qw in q_sub:
        if len(qw) < 2:
            continue
        for cw in c_sub:
            if len(cw) < 2:
                continue
            if qw in cw or cw in qw:
                return True
    return False


def find_covered_query_terms(q_sub, c_sub):
    covered = set()
    for qw in q_sub:
        if len(qw) < 2:
            continue
        if qw in c_sub or any(qw in cw or cw in qw for cw in c_sub if len(cw) >= 2):
            covered.add(qw)
    return covered


def expand_tech_synonyms(query_text):
    low = norm_nfkc(query_text).lower()
    expanded_terms = []
    matched_clusters = []
    seen = set()
    for cl in TECH_SYNONYM_CLUSTERS:
        if any(trig.lower() in low for trig in cl["triggers"]):
            matched_clusters.append(cl["name"])
            for term in cl["terms"]:
                tk = term.lower()
                if tk not in seen and tk not in low:
                    seen.add(tk)
                    expanded_terms.append(term)
    return expanded_terms, matched_clusters


def _bm25_chunk_text(c, include_title=False):
    own_h = c.get("has_own_heading")
    if own_h is None:
        own_h = bool(c.get("heading") and c.get("heading") != c.get("doc_title"))
    parts = []
    if include_title and c.get("doc_title"):
        parts.append(c["doc_title"])
    if own_h and c.get("heading"):
        parts.append(c["heading"])
    parts.append(c.get("text", ""))
    return " ".join(parts)


def compute_bm25_scores(query_text, chunks, k1=1.5, b=0.75, include_title=False):
    """プリキャッシュ型BM25転置インデックス（統合記憶・知識・資料チャンク共通エンジン）"""
    if not chunks:
        return []
    _, q_counts = _get_text_tf(query_text)
    if not q_counts:
        return [0.0] * len(chunks)

    N = len(chunks)
    c0, cm, cl = chunks[0], chunks[N // 2], chunks[-1]
    corpus_key = (
        N,
        bool(include_title),
        c0.get("id") or _text_cache_key(c0.get("text", "")),
        cm.get("id") or _text_cache_key(cm.get("text", "")),
        cl.get("id") or _text_cache_key(cl.get("text", "")),
        sum(len(c.get("text", "")) for c in chunks),
    )
    cached_idx = _BM25_CORPUS_CACHE.get(corpus_key)
    if cached_idx is not None:
        doc_lens, df, postings, avgdl, min_eff_dl = cached_idx
    else:
        doc_lens = [0] * N
        df = Counter()
        postings = {}
        total_len = 0
        for i, c in enumerate(chunks):
            t_len, tf_map = _get_text_tf(_bm25_chunk_text(c, include_title=include_title))
            doc_lens[i] = t_len
            total_len += t_len
            for tok, tf in tf_map.items():
                df[tok] += 1
                plist = postings.get(tok)
                if plist is None:
                    postings[tok] = [(i, tf)]
                else:
                    plist.append((i, tf))
        avgdl = max(1.0, total_len / N)
        min_eff_dl = max(12.0, avgdl * 0.45)
        with _CPU_CACHE_LOCK:
            if len(_BM25_CORPUS_CACHE) >= 32:
                _BM25_CORPUS_CACHE.clear()
            _BM25_CORPUS_CACHE[corpus_key] = (doc_lens, df, postings, avgdl, min_eff_dl)

    scores = [0.0] * N
    k1_plus_1 = k1 + 1.0
    one_minus_b = 1.0 - b
    b_div_avgdl = b / avgdl
    for qt, q_mult in q_counts.items():
        plist = postings.get(qt)
        if not plist:
            continue
        df_q = df[qt]
        token_weight = 2.0 if qt.startswith("w:") else 0.55
        idf = math.log(1.0 + (N - df_q + 0.5) / (df_q + 0.5))
        q_factor = token_weight * (2 if q_mult >= 2 else q_mult) * idf * k1_plus_1
        for doc_i, tf in plist:
            dl = doc_lens[doc_i]
            eff_dl = dl if dl > min_eff_dl else min_eff_dl
            scores[doc_i] += q_factor * (tf / (tf + k1 * (one_minus_b + b_div_avgdl * eff_dl)))

    return [round(s, 4) for s in scores]


# ==============================================================================
# 2. 記憶・知識・出典事実の統合スキーマ正規化（ドメイン壁の撤廃）
# ==============================================================================

_GENERIC_SOURCES = frozenset({"", "対話", "一般原理", "参照資料", "記憶・知識", "manual_promoted"})


def infer_unified_meta(text, domain="", source="", verified="", scope=""):
    """
    Ver.10.4 記憶×知識一本化メタ推論:
      - 検索・鮮度調停を分断していた memory/knowledge/record の壁を廃し、
        統合区分はすべて "memory"（記憶・知識）へ統一する。
      - 出典(source)と適用範囲(scope)だけを軽量な来歴メタとして保持する。
    """
    t = str(text or "")
    src = str(source or "").strip()
    if not src:
        if any(k in t for k in ("← 根拠:", "出典:", "資料", "論文", "参照資料", "[一時知識検疫]")):
            src = "参照資料"
        elif any(k in t for k in ("約束", "一緒に", "好み", "ユーザー", "思い出")):
            src = "対話"
        else:
            src = "記憶・知識"
    ver = verified or ("resolved" if "【疑問解消】" in t or "【自律解消】" in t else "verified")
    # 既存JSONや検疫ロジックとの互換のため scope は user / base を維持
    if scope in ("base", "user"):
        sc = scope
    elif domain == "memory" or src in ("対話", "人間確認の解答", "ユーザー明示指定") or any(
        k in t for k in ("ユーザー", "ローカルPC", "手元環境", "自分の", "好み", "約束")
    ):
        sc = "user"
    else:
        sc = "base"
    return "memory", src, ver, sc


def _is_bulk_external_citation(rec):
    """arXiv/Wikipedia/一時知識検疫などの外部自動抽出メモか判定（L1凍結枠の優先順位付け用）"""
    if not isinstance(rec, dict):
        return False
    src = str(rec.get("source") or "").strip()
    txt = str(rec.get("text") or "")
    if txt.startswith(("[一時知識検疫]", "【自律解消】")):
        return True
    return any(src.startswith(p) for p in ("arXiv:", "Wikipedia", "inbox:", "手元:"))


def normalize_unified_entries(raw_items):
    """既存の long_term_memory.json を統合タイムライン形式へ無事故正規化する"""
    entries = []
    seen = set()
    now_iso = datetime.now().isoformat(timespec="seconds")
    for idx, item in enumerate(raw_items or []):
        if isinstance(item, dict):
            text = str(item.get("text", "")).strip()
            entry = {
                "id": item.get("id") or f"ltm_{idx + 1}",
                "text": text,
                "kind": "memory",
                "source_session": item.get("source_session") or now_iso[:10],
                "created_at": item.get("created_at") or now_iso,
                "recall_count": int(item.get("recall_count", item.get("recall_hits", 0)) or 0),
            }
            for _k in (
                "weight", "posture", "is_core", "topic_key", "status", "source_ref",
                "compression_meta", "claim", "condition", "superseded_by",
                "superseded_at", "coexist_with", "resolution_note",
            ):
                if _k in item:
                    entry[_k] = item[_k]
            dom, src, ver, sc = infer_unified_meta(
                text, item.get("domain", ""), item.get("source", ""), item.get("verified", ""), item.get("scope", "")
            )
            entry["domain"] = dom
            entry["source"] = src
            entry["verified"] = ver
            entry["scope"] = sc
        else:
            text = str(item).strip()
            dom, src, ver, sc = infer_unified_meta(text)
            entry = {
                "id": f"ltm_{idx + 1}",
                "text": text,
                "kind": "memory",
                "source_session": now_iso[:10],
                "created_at": now_iso,
                "recall_count": 0,
                "domain": dom,
                "source": src,
                "verified": ver,
                "scope": sc,
            }
        if len(text) >= 4 and text not in seen:
            ring0.ensure_common_fields(
                entry,
                default_status=(item.get("status", "promoted") if isinstance(item, dict) else "promoted"),
                default_source_ref=item.get("source_ref", "") if isinstance(item, dict) else "",
                default_scope=entry.get("scope", "base"),
            )
            seen.add(text)
            entries.append(entry)
    ring0.reconcile_superseded_memories(entries)
    return entries


# ==============================================================================
# 3. 単一パス統合想起（記憶＋知識＋出典事実を一括BM25検索）& L1選出 & 単一年表ビュー
# ==============================================================================

_WEAK_SINGLETONS = frozenset({"論文", "資料", "方針", "ルール", "好み", "習慣", "前提", "時間", "確認"})


def recall_unified_memories(all_entries, user_text, had_saccade=False, exclude_ids=None, limit=None):
    """
    Ver.10.4 単一パス統合タイムライン想起:
      - 記憶・知識・検証済み資料事実のすべてを1つのプールとしてBM25＋主題語＋上位カテゴリ＋出典一致で検索する。
      - 数え上げ質問時は自動で limit=6 へ拡張（通常は 4）。
      - L1凍結枠（exclude_ids）の重複注入を防ぎ、superseded履歴は変更前質問時のみ [変更前の履歴] 付きで想起。
    """
    if not all_entries:
        return []

    excl = set(exclude_ids or ())
    ask_history = ring0.wants_memory_history(user_text)
    ask_enum = ring0.wants_memory_enumeration(user_text)
    eff_limit = int(limit) if limit is not None else (6 if ask_enum else 4)
    if eff_limit <= 0:
        return []

    u_ltm_terms = ring0.extract_ltm_subject_terms(user_text)
    syn_terms, _ = expand_tech_synonyms(user_text)
    cat_terms, _ = ring0.expand_ltm_category_terms(user_text)
    u_syn_terms = ring0.extract_ltm_subject_terms(" ".join(syn_terms)) if syn_terms else set()
    u_cat_terms = ring0.extract_ltm_subject_terms(" ".join(cat_terms)) if cat_terms else set()
    u_low = norm_nfkc(user_text).lower()

    if not had_saccade and not u_ltm_terms and not u_syn_terms and not u_cat_terms:
        return []

    pool = []
    for e in all_entries:
        if not isinstance(e, dict):
            continue
        st_v = str(e.get("status", "promoted"))
        if st_v in ("expired", "purged"):
            continue
        if st_v == "superseded" and not ask_history:
            continue
        if st_v == "promoted" and e.get("id") in excl:
            continue
        pool.append((e, st_v))

    if not pool:
        return []

    bm25_docs = [
        {
            "id": e.get("id") or f"m_{i}",
            "text": f"{e.get('source', '')} {e.get('text', '')}" if e.get("source") not in _GENERIC_SOURCES else e.get("text", ""),
            "heading": "",
            "doc_title": "",
            "has_own_heading": False,
        }
        for i, (e, _) in enumerate(pool)
    ]
    bm25_scores = compute_bm25_scores(user_text, bm25_docs, include_title=False)
    bm25_cat_scores = (
        compute_bm25_scores(" ".join(cat_terms), bm25_docs, include_title=False)
        if cat_terms else [0.0] * len(pool)
    )

    scored = []
    for idx, (e, st_v) in enumerate(pool):
        src = str(e.get("source") or "").strip()
        full_probe = f"{src} {e.get('text', '')}" if src not in _GENERIC_SOURCES else e.get("text", "")
        e_terms = ring0.extract_ltm_subject_terms(full_probe)
        if not e_terms:
            continue

        ov = {
            qt for qt in u_ltm_terms
            if qt in e_terms or any((len(qt) >= 2 and len(et) >= 2 and (qt in et or et in qt)) for et in e_terms)
        }
        syn_ov = {
            qt for qt in u_syn_terms
            if qt in e_terms or any((len(qt) >= 2 and len(et) >= 2 and (qt in et or et in qt)) for et in e_terms)
        }
        cat_ov = {
            qt for qt in u_cat_terms
            if qt in e_terms or any((len(qt) >= 2 and len(et) >= 2 and (qt in et or et in qt)) for et in e_terms)
        }
        strong_single = [
            w for w in ov
            if w not in _WEAK_SINGLETONS and (
                (re.fullmatch(r"[a-z0-9_\-\.]+", w) and len(w) >= 3)
                or (re.fullmatch(r"[ァ-ヶー]+", w) and len(w) >= 3)
                or (len(w) == 1 and w in ring0.LTM_SINGLE_CHAR_NOUNS)
            )
        ]
        src_hit = bool(src and src not in _GENERIC_SOURCES and len(src) >= 3 and src.lower() in u_low)
        bm = bm25_scores[idx]
        bm_cat = bm25_cat_scores[idx]

        matched = (
            src_hit
            or len(ov) >= 2
            or (len(strong_single) >= 1 and bm >= 1.4)
            or (len(syn_ov) >= 2 and bm >= 2.0)
            or (len(cat_ov) >= 2 and bm_cat >= 1.5)
            or (len(cat_ov) >= 1 and bm_cat >= 2.6)
        )
        if not matched:
            continue

        hist_bonus = 1.5 if (ask_history and st_v == "superseded") else 0.0
        src_bonus = 2.8 if src_hit else 0.0
        sc_val = (
            bm + bm_cat * 0.55 + src_bonus + hist_bonus
            + len(ov) * 2.2 + len(strong_single) * 1.5 + len(syn_ov) * 0.8 + len(cat_ov) * 1.2
        )

        line = ring0.format_l1_memory_line(e, include_date=True)
        if src and src not in _GENERIC_SOURCES and src not in line:
            line = f"{line}（出典:{src}）"
        if st_v == "superseded":
            line = f"{line}[変更前の履歴]"
        scored.append((round(sc_val, 3), line))

    scored.sort(key=lambda x: x[0], reverse=True)
    recalled = []
    seen_ln = set()
    for _, ln in scored:
        if ln not in seen_ln:
            seen_ln.add(ln)
            recalled.append(ln)
        if len(recalled) >= eff_limit:
            break
    return ring0.sort_lines_chronologically(recalled)


def select_l1_unified_sections(st, all_entries, max_seated=6, max_staging=4):
    """
    Ver.10.4 統合L1二段スナップショット選出（KV凍結プレフィックス用）:
      - 確定済みの記憶・知識をひとまとめに扱い、コア記憶（最大4件）→ 通常記憶・知識（座りの強さ順）で最大6件を選出。
      - 外部論文の自動検疫メモより、ユーザーとの対話・合意・一般知識を自然に優先する。
      - 未開封の仮置き（pending_memories）は先頭から1始まり番号付きで最大4件選出。
    """
    core_pool = []
    primary_pool = []
    ref_pool = []
    for e in (all_entries or []):
        if not isinstance(e, dict):
            continue
        if str(e.get("status", "promoted")) != "promoted":
            continue
        if e.get("is_core"):
            core_pool.append(e)
        elif _is_bulk_external_citation(e):
            ref_pool.append(e)
        else:
            primary_pool.append(e)

    selected_cores = sorted(core_pool, key=ring0.compute_memory_seat_strength)[-4:]
    rem = max(0, max_seated - len(selected_cores))
    selected_primary = sorted(primary_pool, key=ring0.compute_memory_seat_strength)[-rem:] if rem > 0 else []
    rem2 = max(0, rem - len(selected_primary))
    selected_ref = sorted(ref_pool, key=ring0.compute_memory_seat_strength)[-rem2:] if rem2 > 0 else []

    seated_lines = []
    selected_ids = []
    seen_s = set()
    for rec in selected_cores + selected_primary + selected_ref:
        ln = ring0.format_l1_memory_line(rec, include_date=True)
        if ln and ln not in seen_s:
            seen_s.add(ln)
            seated_lines.append(ln)
            if rec.get("id"):
                selected_ids.append(rec["id"])
        if len(seated_lines) >= max_seated:
            break
    if isinstance(st, dict):
        st["session_l1_ids"] = selected_ids

    unplaced_pool = []
    for p in (st.get("pending_memories") or []):
        if not isinstance(p, dict):
            continue
        ring0.ensure_common_fields(p, default_status="quarantined")
        if p.get("posture") == "floating" or p.get("weight") == "unknown":
            unplaced_pool.append(p)

    staging_lines = []
    seen_g = set()
    for idx_g, rec in enumerate(unplaced_pool[:max_staging], 1):
        ln = ring0.format_l1_staging_line(rec)
        if ln and ln not in seen_g:
            seen_g.add(ln)
            staging_lines.append(f"{idx_g}. {ln.lstrip('・')}")

    return seated_lines, staging_lines, len(unplaced_pool)


def build_unified_memory_view(recalled_lines, saccade_block=""):
    """
    統合タイムライン視界ビルダー（重複折畳み ＋ 単一ブロック統合）:
      - 想起された統合記憶・知識と、手元資料サッカード（既読ポインタ含む）の重複を折り畳み、
        1本の `[記憶・知識・資料メモ]`（または `[記憶・知識メモ]` / `[手元の資料メモ]`）へ束ねて返す。
    """
    dedup_lines, folded_n = ring0.fold_duplicate_memory_lines(recalled_lines, saccade_block)
    _, _, unified_block = ring0.merge_unified_memory_and_saccade(dedup_lines, saccade_block)
    return unified_block, folded_n
