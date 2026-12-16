"""
kernel_ring0.py — 半感情AI（減算認知OS）・Ring 0 認知ECCカーネル (Ver.10.6 心理オノマトペ3軸＋u0配置KV95%＋2極フィードバック版)

設計憲法（Ring 0 / Ring 3 特権分離の3本線）:
  1. 見せない (Read遮断): 内部ロジック・閾値・重み・生数値・ファイルパスはLLM(Ring 3)へ露出しない。
     一方通行バルブは「平常時0文字・非常発火時最大2行の感覚テキスト」のみを押し出す。
  2. 触らせない (Write遮断): LLM出力は死んだテキストとして検品し、仮置き場(quarantined)へ隔離。
     正式記憶(promoted)への昇格は人間の手動承認フラグ(manual_approved=True)のみ許可。
  3. 動かさせない (Exec遮断): 本モジュールは外部通信・LLM呼び出し・自律ループ起動を一切持たない純粋CPU計算層。

Ver.10.3 ステップ1（感情AI化石の完全切除 → モデル非依存・物理3軸化）:
  - 切除済（感情AIブランチへ分離）:
      5対シーソー / 擬似自律神経(symp/para/oxt) / 擬似ホルモン(cort/da/na) /
      到達不能PID(L0_HARD, L2_DISSOC, ζ, α_r, i_tank) / 記憶の色年輪(color_layers, Ch2同色共鳴) / 永遠の謎棚
  - 物理3軸ガバナー（100%到達可能・モデル非依存）:
      ① 疲労 (fatigue) / ② ズレ・資料外飛出 (B1 + drift) / ③ 視界の空白 (gap_mirror + abacus)
"""

import ctypes
import json
import os
import re
import threading
import time
import unicodedata
from datetime import datetime

# ==============================================================================
# 0. 定数・仕様定義
# ==============================================================================

VALID_STATUSES = ("staging", "quarantined", "promoted", "superseded", "expired", "purged")
VALID_WEIGHTS = ("light", "mid", "heavy", "unknown")
VALID_POSTURES = ("floating", "seated")

# 物理軸②（資料外飛び出し・ドリフト強度）
DEFAULT_DRIFT_HOME = 0.0
DEFAULT_DRIFT_MIN = 0.0
DEFAULT_DRIFT_CEILING = 3.5

# 中国語混入マスク
CN_LEAK_PHRASES = (
    "甚至", "出来的", "不同的", "应该", "没有", "因为", "所以", "但是",
    "这个", "那个", "可以", "进行", "非常", "问题", "通过", "需要",
    "信息", "不了", "做完", "吃って", "關鍵", "短路", "一天",
    "嵌套", "交叉検証", "交叉验证", "那辺", "多功能", "深掘り也",
    "什么的", "比如", "以后", "和无", "无塩", "里没有",
)

# 例外バイパス（明示語句ヒット → 自動昇格ゼロで手動✓検疫止め）
EXCEPTION_BYPASS_RE = re.compile(
    r"(?:覚えておいて|覚えてて|忘れないで|記憶しておいて|前提として固定|共有前提にして|"
    r"メモしておいて|これは確定|ずっと覚えて|方針として固定|ルールとして固定)"
)

# CPU物理検品2種（条件落ち・逃げ言葉）
NUM_UNIT_TOKEN_RE = re.compile(
    r"\d+(?:\.\d+)?\s*(?:%|％|倍|ms|秒|分|時間|日|晩|件|回|ターン|GB|MB|KB|MiB|GiB|TB|"
    r"kW|W|V|Hz|℃|°C|円|トークン|tokens|語|層|枠|B|M|K|x|X)"
    r"|\b\d+(?:\.\d+)?\s*(?:vs|VS)\s*\d+(?:\.\d+)?\b"
    r"|\b(?:Ring\s*[03]|Layer\s*[0-3]|Gear\s*[1-3]|S[1-3]|TTL\s*=\s*\d+)\b",
    re.IGNORECASE,
)

LIMITER_WORDS = (
    "のみ", "限定", "以上", "以下", "未満", "以内", "超過", "最大", "最小", "上限", "下限",
    "ただし", "場合", "限り", "除く", "除外", "以外", "禁止", "必須", "不可", "非対応",
    "ローカル", "オフライン", "手動", "自動", "1晩", "一時", "未記載", "未検証", "条件",
)

WEASEL_WORDS_RE = re.compile(
    r"(?:基本的に|ほぼ|だいたい|およそ|一般的には|概ね|おおむね|ある程度|たぶん|おそらく|"
    r"〜しがち|しがち|みたいな|とか|などなど|わりと|結構|けっこう|なんとなく)"
)

# 統合CPU-B1（訂正語4種＋齟齬共起＋過一般化検知）
B1_CORRECTION_GROUPS = {
    "deny": re.compile(r"(?:違う|ちがう|そうじゃない|そうではなく|間違い|誤り|誤解|勘違い)"),
    "mismatch": re.compile(r"(?:ズレて|ずれて|噛み合って|かみ合って|的外れ|論点が|話が飛|すれ違)"),
    "dismiss": re.compile(r"(?:わかってない|分かってない|雑じゃない|聞いてない|ちゃんと見て|読めてない)"),
    "loop": re.compile(r"(?:同じこと|ループ|堂々巡り|さっきも言|繰り返|話が戻)"),
}
B1_DISCREPANCY_COOCCUR_RE = re.compile(
    r"(?:さっき|前|設計書|資料|原文|コード|仕様).{0,18}(?:違う|逆|矛盾|食い違|一致しない|書いてない|入っていない)"
)
B1_TECH_SHIFT_RE = re.compile(
    r"(?:思考パートナー|検証を続け|切り替え|切り換え|真面目に|本題に戻|実験設計|バイアス|切り分け)"
)
B1_OVERGEN_RE = re.compile(r"(?:常に|絶対|必ず|すべて|全て|完全に|万能|一切|確実に)")
B1_COND_RE = re.compile(
    r"(?:条件|前提|場合|限り|依存|次第|とき|際|範囲|ただし|一方|比較|制約|未記載|記載はない|記述がない|可能性|示唆)"
)
B1_BASE_SCOPE_RE = re.compile(
    r"(?:仕様|設計|数値|論文|資料|コード|エラー|バグ|計算|物理|電力|ボイラ|変電所|API|JSON|KV|VRAM|PDF|GPU|CPU|PID|式|閾値|モデル|実装)"
)
B1_USER_SCOPE_RE = re.compile(
    r"(?:気持ち|気分|好み|価値観|どう思う|やりたい|迷って|どっちが好き|どうしたい|しんどい|嬉しい|寂しい|本音|狙い|意図|"
    r"距離感|関係性|話したい|思っている|望んで|求めて|心地よ|ユーザーは|相手は|先輩は)"
)

TOPIC_STOPWORDS = {
    "こと", "もの", "ため", "これ", "それ", "あれ", "ここ", "そこ", "よう", "など",
    "場合", "方法", "結果", "状態", "内容", "部分", "全体", "現在", "最初", "最後",
    "質問", "確認", "説明", "記載", "使用", "利用", "問題", "課題", "理由", "前提",
    "条件", "構造", "仕組み", "定義", "ユーザー", "システム", "テキスト", "データ",
    "先輩", "わたし", "あなた", "今回", "さっき", "結局", "具体的", "教えて", "どう",
    "ズレ", "全然", "誤解", "勘違", "間違", "的外", "堂々", "ループ", "本当", "実際",
}


# ==============================================================================
# 1. 決定論的正規化・認知3状態記憶（確定/更新/保留）・保護ロック・REM検算パーサ
# ==============================================================================

def norm_nfkc(text):
    return unicodedata.normalize("NFKC", str(text or ""))


def normalize_topic_key(text, max_terms=4):
    nt = norm_nfkc(text).lower()
    tokens = []
    seen = set()
    for m in re.findall(r"[a-z][a-z0-9_\-\.]{1,}|[0-9]+(?:\.[0-9]+)?[a-z%]+", nt):
        tok = m.strip("._-")
        if len(tok) >= 2 and tok not in TOPIC_STOPWORDS and tok not in seen:
            seen.add(tok)
            tokens.append(tok)
    for m in re.findall(r"[ァ-ヶー]{2,}", norm_nfkc(text)):
        if m not in TOPIC_STOPWORDS and m.lower() not in seen:
            seen.add(m.lower())
            tokens.append(m)
    for m in re.findall(r"[一-龥々]{2,8}", norm_nfkc(text)):
        if m not in TOPIC_STOPWORDS and m not in seen:
            seen.add(m)
            tokens.append(m)
    if not tokens:
        compact = re.sub(r"\s+", "", nt)[:16]
        return compact or "general"
    return "::".join(tokens[:max_terms])


def infer_scope(text, explicit_scope=""):
    if explicit_scope in ("base", "user"):
        return explicit_scope
    t = norm_nfkc(text)
    if len(B1_USER_SCOPE_RE.findall(t)) > len(B1_BASE_SCOPE_RE.findall(t)):
        return "user"
    return "base"


# LTM全件動的サッカード＆鮮度スーパーシード用（純CPU・決定論的）
LTM_FUNC_STOPWORDS = {
    "こと", "もの", "ため", "これ", "それ", "あれ", "ここ", "そこ", "よう", "など",
    "場合", "状態", "内容", "現在", "最初", "最後", "以上", "以下", "必要", "可能",
    "確認", "記憶", "記録", "メモ", "覚え", "教えて", "どう", "何番", "何時", "何月",
    "何曜日", "いつ", "どこ", "どれ", "誰", "最新", "以前", "変更", "換装", "移行",
    "更新", "固定", "設定", "搭載", "使用", "利用", "同意", "約束", "習慣", "ある",
    "いる", "する", "なる", "行う", "行っ", "決め", "作っ", "好ん", "飲ん", "絞っ",
    "メイン", "ローカル", "一番", "毎週", "毎年", "テスト", "検証", "話", "件", "前",
    "the", "and", "for", "with", "that", "this", "from", "are", "was", "have", "not",
}
_LTM_VALUE_NUM_RE = re.compile(
    r"\d+(?:\.\d+)?\s*(?:%|％|gb|mb|kb|tb|w|kw|v|hz|ms|秒|分|時|時間|日|月|年|番|行|件|回|倍|b|m|k|円|万|ドル)?"
    r"|(?:月曜|火曜|水曜|木曜|金曜|土曜|日曜)(?:日)?"
    r"|(?:rtx|gtx|rx|amd|intel|nvidia|geforce|radeon)(?:\s*\d{3,4})?",
    re.IGNORECASE,
)
_LTM_UPDATE_VERB_RE = re.compile(
    r"(?:変更|換装|引っ越|引越|移行|更新|廃止|乗り換|切り替|切替|改め|から.{1,20}へ)"
)
_LTM_HISTORY_ASK_RE = re.compile(
    r"(?:変更前|換装前|引っ越し前|引越前|移行前|乗り換え前|元々|もともと|以前は|以前って|以前はどの|昔は|前は|過去の経緯|変遷|履歴)"
)
_LTM_ENUM_ASK_RE = re.compile(
    r"(?:いくつ|何個|何件|何日|何回|何枚|何本|何台|何人|何種類|何冊|何軒|全部で|合計|一覧|これまで(?:に)?|すべて挙げ|全て挙げ)"
)
_DATE_YYYYMMDD_RE = re.compile(r"(?<!\d)(\d{4}-\d{2}-\d{2})(?!\d)")

# 日常会話で中核になる1文字具体名詞（2文字フィルタでの取りこぼし防止）
LTM_SINGLE_CHAR_NOUNS = frozenset(
    "犬猫車本花絵服靴傘家店山海川魚鳥虫薬酒茶米肉棚机窓壁床鍵庭牛馬羊鶏豚"
)

# 汎用カテゴリ上位語→下位語展開（純CPU・Embeddingゼロの連想補完）
LTM_CATEGORY_EXPANSIONS = (
    {
        "name": "ペット・犬",
        "triggers": ("犬種", "愛犬", "子犬", "犬", "ワンちゃん", "ペット"),
        "terms": ("犬", "犬種", "愛犬", "子犬", "レトリバー", "柴犬", "プードル", "コーギー", "ダックス", "チワワ", "ブルドッグ", "ポメラニアン", "ラブラドール", "ハスキー", "散歩", "ドッグ"),
    },
    {
        "name": "家具・インテリア",
        "triggers": ("家具", "インテリア"),
        "terms": ("机", "デスク", "椅子", "チェア", "テーブル", "ソファ", "ベッド", "本棚", "シェルフ", "チェスト", "タンス", "ラック", "キャビネット", "スツール", "ドレッサー", "テレビ台", "棚", "引き出し", "IKEA", "ニトリ"),
    },
    {
        "name": "植物・園芸",
        "triggers": ("植物", "観葉植物", "園芸", "ガーデニング"),
        "terms": ("観葉植物", "鉢植え", "花", "蘭", "ラン", "シダ", "ハーブ", "サボテン", "多肉", "モンステラ", "ポトス", "フィカス", "バジル", "ミント", "ローズマリー", "アイビー", "パキラ", "ガジュマル", "苔", "苗", "植木"),
    },
    {
        "name": "キッチン・台所",
        "triggers": ("キッチン", "台所"),
        "terms": ("キッチン", "台所", "蛇口", "シンク", "トースター", "コーヒーメーカー", "エスプレッソ", "電子レンジ", "冷蔵庫", "炊飯器", "マット", "カトラリー", "調理台", "カウンター", "棚", "フライパン", "鍋"),
    },
    {
        "name": "信仰・宗教行事",
        "triggers": ("信仰", "宗教", "教会活動"),
        "terms": ("教会", "礼拝", "ミサ", "聖書", "福音書", "祈り", "讃美歌", "牧師", "神父", "寺", "神社", "参拝", "勉強会", "クリスマス"),
    },
    {
        "name": "音楽・音源",
        "triggers": ("音楽", "アルバム", "EP", "レコード"),
        "terms": ("アルバム", "EP", "レコード", "CD", "シングル", "Spotify", "ライブ", "コンサート", "フェス", "ギター", "ピアノ", "曲", "バンド"),
    },
)


def expand_ltm_category_terms(text):
    """質問文に含まれる上位カテゴリ語・1文字具体名詞から、純CPUで関連下位語を展開する"""
    nt = norm_nfkc(text)
    expanded = []
    matched_names = []
    seen = set()
    for cl in LTM_CATEGORY_EXPANSIONS:
        if any(trig in nt for trig in cl["triggers"]):
            matched_names.append(cl["name"])
            for term in cl["terms"]:
                tk = term.lower()
                if tk not in seen:
                    seen.add(tk)
                    expanded.append(term)
    return expanded, matched_names


def extract_ltm_value_tokens(text):
    """知識更新の差分検出用：数値・単位・曜日・GPU名などの値トークンを抽出する"""
    nt = norm_nfkc(text).lower()
    vals = set()
    for m in _LTM_VALUE_NUM_RE.findall(nt):
        tok = re.sub(r"\s+", "", m.strip())
        if tok and len(tok) >= 2:
            vals.add(tok)
    return vals


def extract_ltm_subject_terms(text, strip_values=False):
    """
    LTM専用の主題語抽出:
    - 英字識別子(2文字以上)、カタカナ(2文字以上)、漢字塊(2文字以上)を抽出
    - 4文字以上の漢字複合語は2字の前後核も補助展開
    - 1文字具体名詞（犬/猫/車/花/棚/机 等）も単独・先頭文字から抽出して取りこぼしを防ぐ
    """
    nt = norm_nfkc(text)
    work = _LTM_VALUE_NUM_RE.sub(" ", nt) if strip_values else nt
    terms = set()
    for m in re.findall(r"[A-Za-z][A-Za-z0-9_\-\.]{1,}", work):
        low = m.strip("._-").lower()
        if len(low) >= 2 and low not in LTM_FUNC_STOPWORDS:
            terms.add(low)
    for m in re.findall(r"[ァ-ヶー]{2,}", work):
        if m not in LTM_FUNC_STOPWORDS:
            terms.add(m)
    for m in re.findall(r"[一-龥々]{2,10}", work):
        if m not in LTM_FUNC_STOPWORDS:
            terms.add(m)
        if len(m) >= 4:
            for sub in (m[:2], m[-2:]):
                if sub not in LTM_FUNC_STOPWORDS:
                    terms.add(sub)
        if m[0] in LTM_SINGLE_CHAR_NOUNS:
            terms.add(m[0])
        if m[-1] in LTM_SINGLE_CHAR_NOUNS:
            terms.add(m[-1])
    for ch in re.findall(r"(?<![一-龥々])[一-龥々](?![一-龥々])", work):
        if ch in LTM_SINGLE_CHAR_NOUNS:
            terms.add(ch)
    return terms


def wants_memory_history(user_text):
    """ユーザーが変更前の旧情報・経緯を明示的に尋ねているか判定"""
    return bool(_LTM_HISTORY_ASK_RE.search(norm_nfkc(user_text)))


def wants_memory_enumeration(user_text):
    """ユーザーが複数セッション横断の数え上げ・列挙を求めているか判定"""
    return bool(_LTM_ENUM_ASK_RE.search(norm_nfkc(user_text)))


def _record_sort_time(rec):
    if not isinstance(rec, dict):
        return ""
    ca = str(rec.get("created_at") or "").strip()
    if ca:
        return ca
    ss = str(rec.get("source_session") or "").strip()
    return f"{ss}T00:00:00" if _DATE_YYYYMMDD_RE.fullmatch(ss) else ""


def _record_date_tag(rec):
    if not isinstance(rec, dict):
        return ""
    for k in ("source_session", "created_at"):
        val = str(rec.get(k) or "").strip()
        m = _DATE_YYYYMMDD_RE.search(val)
        if m:
            return m.group(1)
    return ""


def _is_coexisting_pair(rec_a, rec_b):
    id_a = str((rec_a or {}).get("id") or "")
    id_b = str((rec_b or {}).get("id") or "")
    if not id_a or not id_b:
        return False
    co_a = rec_a.get("coexist_with") or []
    co_b = rec_b.get("coexist_with") or []
    return (id_b in co_a) or (id_a in co_b)


def _is_distinct_external_doc_pair(old_r, new_r):
    """異なる外部論文・外部資料同士の出典ペアは、明示更新語が無い限り誤って上書きしない"""
    def _ext_src(rec):
        s = str(rec.get("source") or "").strip()
        if any(s.startswith(p) for p in ("arXiv:", "Wikipedia", "手元:", "inbox:")):
            return s
        return ""
    s_old, s_new = _ext_src(old_r), _ext_src(new_r)
    return bool(s_old and s_new and s_old != s_new)


def reconcile_superseded_memories(entries, return_conflicts=False):
    """
    Ver.10.4 記憶×知識一本化・保護ロック付き鮮度スーパーシード調停（純CPU・減算憲法完全準拠）:
    - memory / knowledge / record の壁を撤廃し、統合タイムライン上の全 promoted 記憶・知識を横断比較する。
    - light / mid の非コア記憶のみ自動で履歴棚（status='superseded'）へ退避する。
    - is_core / heavy / unknown の保護記憶は自動降格を物理禁止し、protected_conflicts として
      人間確認へ残す（人間の解答と1タップ承認でのみ確定・更新または共存解除する）。
    """
    items = [e for e in (entries or []) if isinstance(e, dict)]
    if len(items) < 2:
        return (0, []) if return_conflicts else 0

    indexed = list(enumerate(items))
    indexed.sort(key=lambda pair: (_record_sort_time(pair[1]), pair[0]))

    changed = 0
    protected_conflicts = []
    seen_pairs = set()
    for pos_new in range(1, len(indexed)):
        _, new_r = indexed[pos_new]
        if new_r.get("status", "promoted") != "promoted":
            continue
        new_txt = str(new_r.get("text") or "").strip()
        new_subj = extract_ltm_subject_terms(new_txt, strip_values=True)
        if len(new_subj) < 2:
            continue
        new_vals = extract_ltm_value_tokens(new_txt)
        new_has_upd = bool(_LTM_UPDATE_VERB_RE.search(new_txt))
        new_ts = _record_sort_time(new_r)

        for pos_old in range(0, pos_new):
            _, old_r = indexed[pos_old]
            if old_r.get("status", "promoted") != "promoted":
                continue
            dom_old = str(old_r.get("domain") or "memory")
            if _is_distinct_external_doc_pair(old_r, new_r) and not new_has_upd:
                continue
            if _is_coexisting_pair(old_r, new_r):
                continue
            old_txt = str(old_r.get("text") or "").strip()
            if not old_txt or old_txt == new_txt:
                continue
            old_ts = _record_sort_time(old_r)
            if old_ts and new_ts and new_ts <= old_ts and not new_has_upd:
                continue

            old_subj = extract_ltm_subject_terms(old_txt, strip_values=True)
            if len(old_subj) < 2:
                continue

            overlap = new_subj & old_subj
            min_len = min(len(new_subj), len(old_subj))
            if len(overlap) < 2 or (len(overlap) / max(1, min_len)) < 0.50:
                continue

            old_vals = extract_ltm_value_tokens(old_txt)
            vals_changed = bool((old_vals or new_vals) and (old_vals != new_vals) and (new_vals - old_vals))
            if not (vals_changed or new_has_upd):
                continue

            # 保護憲法: is_core / heavy / unknown は自動降格を物理禁止し人間確認へ残す
            can_auto, lock_reason = can_delete_memory_record(old_r, user_confirmed=False)
            if not can_auto:
                pkey = (str(old_r.get("id") or ""), str(new_r.get("id") or ""))
                if pkey not in seen_pairs:
                    seen_pairs.add(pkey)
                    protected_conflicts.append({
                        "old_id": pkey[0],
                        "old_text": old_txt,
                        "old_date": _record_date_tag(old_r),
                        "old_lock_reason": lock_reason,
                        "new_id": pkey[1],
                        "new_text": new_txt,
                        "new_date": _record_date_tag(new_r),
                        "shared_terms": sorted(overlap)[:6],
                        "domain": dom_old,
                    })
                continue

            old_r["status"] = "superseded"
            old_r["superseded_by"] = str(new_r.get("id") or "")
            old_r["superseded_at"] = new_ts or datetime.now().isoformat(timespec="seconds")
            changed += 1

    return (changed, protected_conflicts) if return_conflicts else changed


def format_memory_conflict_line(conflict):
    """保護記憶の食い違いを該当話題のターン末尾へ1行だけ事実提示する（命令文ゼロ・平常時0文字）"""
    if not isinstance(conflict, dict):
        return ""
    od = str(conflict.get("old_date") or "").strip()
    nd = str(conflict.get("new_date") or "").strip()
    ot = re.sub(r"\s+", " ", str(conflict.get("old_text") or "")).strip()[:64]
    nt = re.sub(r"\s+", " ", str(conflict.get("new_text") or "")).strip()[:64]
    if not ot or not nt:
        return ""
    od_s = f"[{od}]" if od else "[以前]"
    nd_s = f"[{nd}]" if nd else "[新しい方]"
    return f"[記憶の食い違い: {od_s}「{ot}」と {nd_s}「{nt}」の2つが並んでいる（まだ未確認）]"


def resolve_protected_conflict(entries, old_id, new_id, decision, user_note="", user_confirmed=False):
    """
    保護記憶の衝突を人間の確認（user_confirmed=True）と解答で確定する（Ring 0 Write遮断遵守）:
      - decision == 'supersede_old': 旧保護記憶を履歴棚(superseded)へ移し、新記憶へ人間の解答を反映
      - decision == 'keep_both'    : 別物として相互共存(coexist_with)登録し、衝突を解除
      - decision == 'keep_old'     : 旧保護記憶を正とし、新記憶を履歴棚(superseded)へ退避
    """
    if not user_confirmed:
        raise PermissionError("Ring 0 保護ロック: is_core / heavy / unknown 記憶の衝突解決には人間確認(user_confirmed=True)が必須です")
    if decision not in ("supersede_old", "keep_both", "keep_old"):
        raise ValueError(f"未対応の解決方針: {decision}")

    old_r = next((e for e in (entries or []) if isinstance(e, dict) and e.get("id") == old_id), None)
    new_r = next((e for e in (entries or []) if isinstance(e, dict) and e.get("id") == new_id), None)
    if old_r is None or new_r is None:
        raise KeyError("衝突対象の記憶IDが見つかりません")

    now_iso = datetime.now().isoformat(timespec="seconds")
    clean_note = re.sub(r"\s+", " ", str(user_note or "")).strip()[:140]
    note_memory_text = ""

    if decision == "supersede_old":
        old_r["status"] = "superseded"
        old_r["superseded_by"] = str(new_id)
        old_r["superseded_at"] = now_iso
        if clean_note:
            new_r["resolution_note"] = clean_note
            if clean_note not in str(new_r.get("text", "")):
                note_memory_text = f"{new_r.get('text', '').rstrip('。')}（確認メモ: {clean_note}）"
        summary = "人間の確認により新しい記憶へ更新し、旧記憶を履歴棚へ退避しました"
    elif decision == "keep_both":
        co_old = list(old_r.get("coexist_with") or [])
        co_new = list(new_r.get("coexist_with") or [])
        if str(new_id) not in co_old:
            co_old.append(str(new_id))
        if str(old_id) not in co_new:
            co_new.append(str(old_id))
        old_r["coexist_with"] = co_old
        new_r["coexist_with"] = co_new
        if clean_note:
            old_r["resolution_note"] = clean_note
            new_r["resolution_note"] = clean_note
            note_memory_text = clean_note if len(clean_note) >= 8 else ""
        summary = "人間の確認により別々の記憶として両方残す設定へ確定しました"
    else:  # keep_old
        new_r["status"] = "superseded"
        new_r["superseded_by"] = str(old_id)
        new_r["superseded_at"] = now_iso
        if clean_note:
            old_r["resolution_note"] = clean_note
        summary = "人間の確認により元の大切な記憶を残し、新しい方を履歴棚へ退避しました"

    for rec in (old_r, new_r):
        ensure_common_fields(rec)
        rec["compression_meta"].setdefault("audit_history", []).append({
            "at": now_iso,
            "from": "conflict",
            "to": decision,
            "reason": clean_note or f"human_resolved:{decision}",
        })
        rec["compression_meta"]["audit_history"] = rec["compression_meta"]["audit_history"][-10:]

    return {
        "decision": decision,
        "summary": summary,
        "user_note": clean_note,
        "note_memory_text": note_memory_text,
        "old_id": old_id,
        "new_id": new_id,
    }


_CONFLICT_BOTH_RE = re.compile(r"(?:両方|どっちも|別々|別物|別の|サブ機|2台|二台|併用|使い分け|どちらも残)")
_CONFLICT_NEW_RE = re.compile(r"(?:換装|変更|更新|乗り換|移行|新しい方|最新の方|書き換え|そっちが最新|今は.{1,16}だよ)")
_CONFLICT_OLD_RE = re.compile(r"(?:古い方|前の方|元の方|変わらない|変わってない|勘違い|そのまま)")


def detect_memory_conflict_intent(user_text, reply_text="", conflict=None, was_followup=False):
    """保護記憶の食い違い確認用・会話内1タップ確定カード生成（自動書換ゼロ）"""
    if not isinstance(conflict, dict) or not conflict.get("old_id") or not conflict.get("new_id"):
        return None
    ut = norm_nfkc(user_text).strip()
    recommended = "supersede_old"
    if _CONFLICT_BOTH_RE.search(ut):
        recommended = "keep_both"
    elif _CONFLICT_OLD_RE.search(ut) and not _CONFLICT_NEW_RE.search(ut):
        recommended = "keep_old"
    elif _CONFLICT_NEW_RE.search(ut):
        recommended = "supersede_old"

    suggested_note = ut[:100] if (was_followup or _CONFLICT_BOTH_RE.search(ut) or _CONFLICT_NEW_RE.search(ut) or _CONFLICT_OLD_RE.search(ut)) else ""
    od = conflict.get("old_date") or "以前"
    nd = conflict.get("new_date") or "最新"
    return {
        "kind": "memory_conflict",
        "old_id": conflict["old_id"],
        "new_id": conflict["new_id"],
        "old_date": od,
        "new_date": nd,
        "old_text": str(conflict.get("old_text") or "")[:70],
        "new_text": str(conflict.get("new_text") or "")[:70],
        "lock_reason": conflict.get("old_lock_reason", "protected"),
        "recommended": recommended,
        "suggested_note": suggested_note,
        "summary": f"大切な記憶の食い違い確認（[{od}] vs [{nd}]）",
    }


def ensure_common_fields(
    record,
    default_status="promoted",
    default_source_ref="",
    default_scope="",
    default_weight="",
    default_posture="",
):
    """Ver.10.3: 認知3状態（確定/更新/保留）＋保護ロックのみ保持し、感情色年輪フィールドを自動除去"""
    if not isinstance(record, dict):
        return record
    txt = str(record.get("text") or record.get("claim") or "").strip()
    if not record.get("topic_key"):
        record["topic_key"] = normalize_topic_key(txt)
    st_val = str(record.get("status") or "").strip()
    if st_val not in VALID_STATUSES:
        record["status"] = default_status if default_status in VALID_STATUSES else "quarantined"
    if not record.get("source_ref"):
        record["source_ref"] = str(default_source_ref or record.get("source") or "direct:conversation")
    if not record.get("scope") or record.get("scope") not in ("base", "user"):
        record["scope"] = infer_scope(txt, default_scope)

    record["size_bytes"] = len(txt.encode("utf-8"))

    pos = str(record.get("posture") or "").strip()
    if pos not in VALID_POSTURES:
        pos = default_posture if default_posture in VALID_POSTURES else ("seated" if record["status"] == "promoted" else "floating")
    record["posture"] = pos

    w_val = str(record.get("weight") or "").strip()
    if w_val not in VALID_WEIGHTS:
        if default_weight in VALID_WEIGHTS:
            w_val = default_weight
        elif record["status"] in ("staging", "quarantined") or pos == "floating":
            w_val = "unknown"
        else:
            w_val = "mid"
    record["weight"] = w_val
    record["is_core"] = bool(record.get("is_core", False))

    # 感情AI側の化石フィールドを掃除（is_core / weight / posture の保護ロックは温存）
    for _ob in ("weight_meta", "relation_lens", "color_layers", "cooldown_until", "core_type"):
        record.pop(_ob, None)

    cmeta = record.get("compression_meta")
    if not isinstance(cmeta, dict):
        cmeta = {}
    cmeta.setdefault("compressed", bool(record.get("claim") or record.get("condition")))
    cmeta.setdefault("red_flags", [])
    cmeta.setdefault("dropped_tokens", [])
    cmeta.setdefault("weasel_words", [])
    cmeta.setdefault("audit_history", [])
    record["compression_meta"] = cmeta

    rh = int(record.get("recall_hits", record.get("recall_count", 0)) or 0)
    record["recall_hits"] = rh
    if "recall_count" in record:
        record["recall_count"] = rh
    return record


def compute_memory_seat_strength(record):
    """L1選出用の認知的優先度（コア・重み・参照回数・作成順：感情色ゼロ）"""
    if not isinstance(record, dict):
        return (0, 0, 0, "")
    is_core = 1 if record.get("is_core") else 0
    w_rank = {"heavy": 3, "mid": 2, "light": 1, "unknown": 0}.get(str(record.get("weight") or "mid"), 1)
    recalls = int(record.get("recall_hits", record.get("recall_count", 0)) or 0)
    created = str(record.get("created_at") or "")
    return (is_core, w_rank, recalls, created)


# 後方互換エイリアス
compute_ring_seat_strength = compute_memory_seat_strength


def can_delete_memory_record(record, user_confirmed=False):
    if not isinstance(record, dict):
        return True, "non_dict"
    ensure_common_fields(record)
    if user_confirmed:
        return True, "user_confirmed"
    if record.get("weight") == "unknown":
        return False, "blocked_unknown_weight"
    if record.get("is_core"):
        return False, "blocked_core_memory"
    if record.get("weight") == "heavy":
        return False, "blocked_heavy_weight"
    return True, "allowed"


def describe_grey_staging_layer(count):
    """未開封の仮置き（SYS:0・命令文0文字・事実状態のみ）"""
    n = max(0, int(count or 0))
    if n == 0:
        return {
            "count": 0,
            "tier": "clear",
            "label": "",
            "ui_label": "整理済み（未開封0件）",
            "edge_stamp": "",
        }
    tier = "thin" if n <= 2 else ("cloudy" if n <= 4 else "dense")
    lbl = f"未開封の仮置き({n}件)"
    return {
        "count": n,
        "tier": tier,
        "label": lbl,
        "ui_label": lbl,
        "edge_stamp": f"[仮置き同期: 机の端に{lbl}がある]",
    }


def compute_staging_sig(pending_memories):
    """仮置き棚の現在状態シグネチャ（増減・全消し・確定・Undo・条件編集の差分検知用）"""
    parts = []
    for p in (pending_memories or []):
        if not isinstance(p, dict):
            continue
        if p.get("posture", "floating") == "floating" or p.get("weight", "unknown") == "unknown":
            pid = str(p.get("id") or "")
            cl = str(p.get("claim") or p.get("text") or "")[:36]
            cd = str(p.get("condition") or "")[:24]
            parts.append(f"{pid}:{cl}:{cd}")
    return "|".join(parts)


def build_staging_sync_line(pending_memories, event_note=""):
    """L1無改ざん（KV維持）のまま、仮置きの増減・全消し・確定・Undoを1行で同期するエッジタグ"""
    unplaced = [
        p for p in (pending_memories or [])
        if isinstance(p, dict) and (p.get("posture", "floating") == "floating" or p.get("weight", "unknown") == "unknown")
    ]
    n = len(unplaced)
    ev = str(event_note or "").strip()
    if n == 0:
        head = ev or "机の端の未開封の仮置きを整理済み"
        return f"[仮置き同期: {head}（現在0件・机の端は空）]"
    previews = []
    for idx1, p in enumerate(unplaced[:4], 1):
        cl = re.sub(r"\s+", " ", str(p.get("claim") or p.get("text") or "")).strip()
        if len(cl) > 26:
            cl = cl[:25] + "…"
        previews.append(f"{idx1}. {cl}")
    more = f" 他{n - 4}件" if n > 4 else ""
    head = ev or "机の端の未開封の仮置きを更新"
    return f"[仮置き同期: {head}（現在{n}件: {' / '.join(previews)}{more}）]"


# まばたきサッカード（Post-Reply Saccade・ツール呼出ゼロの能動的な読み）
REPLY_HESITATION_RE = re.compile(
    r"(?:かもしれない|かもしれな|未確認|たしか|記憶が曖昧|推測|はっきりしな|確認してな|確認が必要|"
    r"書いてあったか|載ってたか|載っていたか|だったかな|だったはず|気がする|曖昧|断言できな|定かではな)"
)
REPLY_DOC_HINT_RE = re.compile(
    r"(?:Table\s*\d+|Fig(?:ure)?\.?\s*\d+|資料|論文|PDF|ベンチマーク|実験結果|セクション)",
    re.IGNORECASE,
)


def should_run_blink_saccade(reply_text):
    """返答中にためらい・未確認表現、または資料言及があればCPU側で1回だけまばたきサッカードを試みる"""
    rt = norm_nfkc(reply_text).strip()
    if len(rt) < 12:
        return False
    return bool(REPLY_HESITATION_RE.search(rt) or REPLY_DOC_HINT_RE.search(rt))


def format_blink_bookmark_line(bookmark):
    """まばたきサッカードで見つけた未参照チャンクを次ターン末尾へ1行だけ添えるしおり"""
    if not isinstance(bookmark, dict):
        return ""
    heading = re.sub(r"\s+", " ", str(bookmark.get("heading") or "")).strip()[:40]
    excerpt = re.sub(r"\s+", " ", str(bookmark.get("excerpt") or "")).strip()[:120]
    if not heading and not excerpt:
        return ""
    if heading and excerpt:
        return f"[机のしおり: 前回の話に関連しそうな記述が手元資料『{heading}』にある（{excerpt}）]"
    return f"[机のしおり: 手元資料『{heading or excerpt}』に関連記述あり]"


def format_l1_memory_line(record, include_date=True):
    """Ver.10.3: 認知3状態ベース（日付＋本文＋未確認時のみタグ、感情色タグなし）"""
    if not isinstance(record, dict):
        s = str(record or "").strip()
        return f"・{s}" if s and not s.startswith("・") else s
    ensure_common_fields(record)
    txt = str(record.get("text") or record.get("claim") or "").strip()
    if not txt:
        return ""
    clean = txt.lstrip("・").strip()
    d_tag = _record_date_tag(record) if include_date else ""
    prefix = f"・[{d_tag}] " if d_tag else "・"
    if record.get("posture") == "floating" or record.get("weight") == "unknown":
        return f"{prefix}{clean}[保留・未確認]"
    return f"{prefix}{clean}"


# 後方互換エイリアス
format_l1_parallax_line = format_l1_memory_line


def format_l1_staging_line(record):
    """L1仮置き棚用の1行整形（本体＋夢検算の引っかかりのみ）"""
    if not isinstance(record, dict):
        s = str(record or "").strip()
        return f"・{s}" if s and not s.startswith("・") else s
    txt = str(record.get("text") or record.get("claim") or "").strip()
    if not txt:
        return ""
    body = txt if txt.startswith("・") else f"・{txt}"
    da = record.get("dream_audit")
    if isinstance(da, dict) and da.get("status") not in ("", "seated_ok"):
        lbl = str(da.get("label") or "").strip()
        if lbl:
            return f"{body}[検算注意:{lbl}]"
    return body


_STG_CTX_RE = re.compile(
    r"(?:未開封|仮置き|仮メモ|仮記憶|灰色の(?:仮置き)?層|机の端|未配置|記憶候補|メモ確認|残す|流す|捨てて|捨てちゃ|全破棄|中身確認)"
)
_STG_REJECT_ALL_RE = re.compile(
    r"(?:(?:全部|すべて|全て|みんな|まとめて).{0,8}(?:捨て|流し|消し|破棄|片付|いらな|不要|サヨナラ|処分)"
    r"|全(?:消去|破棄|削除)|全部(?:ゴミ|なし|ナシ))"
)
_STG_APPROVE_ALL_RE = re.compile(
    r"(?:(?:全部|すべて|全て|みんな|まとめて).{0,8}(?:残し|残そ|確定|保存|昇格|採用|覚え|記憶に入れ))"
)
_STG_REJECT_WORD_RE = re.compile(r"(?:捨て|流し|消し|破棄|いらな|不要|外し|処分|消そ)")
_STG_APPROVE_WORD_RE = re.compile(r"(?:残し|残そ|確定|保存|昇格|採用|記憶に入れ|覚え)")
_STG_CONFIRM_RE = re.compile(
    r"(?:中身確認した|確認したから大丈夫|確認済み|それで(?:お願い|いい|OK|オッケー)|じゃあ(?:それで|捨て|流し|お願い)|うん[、,。]?\s*(?:お願い|捨て|流し|大丈夫))"
)
_STG_INSPECT_RE = re.compile(
    r"(?:何が書いてある|中身.{0,6}(?:確認|見せ|教え|開)|(?:未開封|仮置き|仮メモ|灰色の|机の端).{0,10}(?:確認|見せ|教え|開|一覧))"
)
_STG_CIRCLED_MAP = {"①": 1, "②": 2, "③": 3, "④": 4, "⑤": 5, "⑥": 6, "⑦": 7, "⑧": 8, "⑨": 9}


def _extract_staging_item_indices(text, max_n):
    nt = norm_nfkc(text)
    nums = []
    for ch, val in _STG_CIRCLED_MAP.items():
        if ch in nt and 1 <= val <= max_n and val not in nums:
            nums.append(val)
    for m in re.finditer(r"(?:#|No\.?\s*)?(\d+)\s*(?:番目?|つ目|件目)?", nt, re.IGNORECASE):
        raw_tok = m.group(0)
        if raw_tok.isdigit():
            continue
        val = int(m.group(1))
        if 1 <= val <= max_n and val not in nums:
            nums.append(val)
    return nums


def detect_staging_action_intent(user_text, reply_text="", pending_memories=None, recent_history=None):
    """会話内1タップ仮置き実行カード検知（Ring 0 純粋CPU・Writeゼロ）"""
    pendings = [p for p in (pending_memories or []) if isinstance(p, dict)]
    n = len(pendings)
    if n == 0:
        return None

    ut = norm_nfkc(user_text).strip()
    rt = norm_nfkc(reply_text).strip()
    hist_tail = " ".join(
        norm_nfkc(str(h.get("display", h.get("content", ""))))[:180]
        for h in (recent_history or [])[-4:]
        if isinstance(h, dict)
    )
    in_ctx = bool(_STG_CTX_RE.search(ut) or _STG_CTX_RE.search(rt) or _STG_CTX_RE.search(hist_tail))
    if not in_ctx:
        return None

    picked_nums = _extract_staging_item_indices(ut, n)
    if picked_nums:
        want_approve = bool(_STG_APPROVE_WORD_RE.search(ut))
        want_reject = bool(_STG_REJECT_WORD_RE.search(ut))
        if want_approve != want_reject:
            items = []
            for idx1 in picked_nums:
                p = pendings[idx1 - 1]
                claim = str(p.get("claim") or p.get("text") or "").strip()
                items.append({
                    "num": idx1,
                    "id": p.get("id", ""),
                    "title": (claim[:34] + "…") if len(claim) > 34 else claim,
                })
            num_lbl = "・".join(f"{it['num']}番" for it in items)
            kind = "approve_items" if want_approve else "reject_items"
            return {
                "kind": kind,
                "count": len(items),
                "total_pending": n,
                "ids": [it["id"] for it in items if it["id"]],
                "items": items,
                "primary_label": (f"✓ {num_lbl}を確定して残す" if want_approve else f"× {num_lbl}を流す"),
                "summary": f"机の端の仮置き（全{n}件中 {num_lbl}）",
            }

    if _STG_REJECT_ALL_RE.search(ut) or (
        _STG_CONFIRM_RE.search(ut) and (_STG_REJECT_ALL_RE.search(rt) or _STG_REJECT_ALL_RE.search(hist_tail))
    ):
        return {
            "kind": "reject_all",
            "count": n,
            "total_pending": n,
            "ids": [p.get("id", "") for p in pendings if p.get("id")],
            "items": [],
            "primary_label": f"× 仮置き{n}件をすべて流す",
            "summary": f"机の端の仮置きメモ（{n}件）",
        }

    if _STG_APPROVE_ALL_RE.search(ut) or (
        _STG_CONFIRM_RE.search(ut) and (_STG_APPROVE_ALL_RE.search(rt) or _STG_APPROVE_ALL_RE.search(hist_tail))
    ):
        return {
            "kind": "approve_all",
            "count": n,
            "total_pending": n,
            "ids": [p.get("id", "") for p in pendings if p.get("id")],
            "items": [],
            "primary_label": f"✓ 仮置き{n}件を確定して残す",
            "summary": f"机の端の仮置きメモ（{n}件）",
        }

    if n == 1:
        p0 = pendings[0]
        if _STG_REJECT_WORD_RE.search(ut) and not _STG_APPROVE_WORD_RE.search(ut):
            return {
                "kind": "reject_all",
                "count": 1,
                "total_pending": 1,
                "ids": [p0.get("id", "")],
                "items": [],
                "primary_label": "× 仮置き1件を流す",
                "summary": "机の端の仮置きメモ（1件）",
            }
        if _STG_APPROVE_WORD_RE.search(ut) and not _STG_REJECT_WORD_RE.search(ut):
            return {
                "kind": "approve_all",
                "count": 1,
                "total_pending": 1,
                "ids": [p0.get("id", "")],
                "items": [],
                "primary_label": "✓ 仮置き1件を確定して残す",
                "summary": "机の端の仮置きメモ（1件）",
            }

    if _STG_INSPECT_RE.search(ut):
        return {
            "kind": "inspect",
            "count": n,
            "total_pending": n,
            "ids": [],
            "items": [],
            "primary_label": f"📝 仮置き{n}件を一覧で開く",
            "summary": f"机の端の仮置きメモ（{n}件）",
        }

    return None


def trim_records_preserving_protected(records, max_items=300, hard_cap=None):
    items = list(records or [])
    if len(items) <= max_items:
        return items
    overflow = len(items) - max_items
    kept = []
    for rec in items:
        if overflow > 0:
            can_del, _ = can_delete_memory_record(rec, user_confirmed=False)
            if can_del:
                overflow -= 1
                continue
        kept.append(rec)
    cap = hard_cap if (hard_cap is not None and hard_cap >= max_items) else max(max_items * 2, max_items + 20)
    if len(kept) > cap:
        kept = kept[-cap:]
    return kept


def parse_rem_dream_audit(dream_text):
    """夜間REM検算パーサ（番号＋判定領域を素直に拾い、警告語を優先）"""
    out = []
    seen_idx = set()
    label_tok = r"(?:座り直しOK|OK|丸め込み|丸め|膨らませ|膨らみ)"
    rx_idx = re.compile(r"(?:#(\d+)|検算\s*[:：]?\s*#?(\d+))")
    rx_verdict = re.compile(
        rf"^(?:[\s:：→⇒\|｜/\-\[\]【】は番件\.\)）]|検算|#\d+)*"
        rf"({label_tok}(?:\s*[\|｜/]\s*{label_tok}(?![ぁ-んァ-ヶ一-龥a-zA-Z0-9]))*)"
        rf"(.*)$",
        re.IGNORECASE,
    )

    for raw_ln in norm_nfkc(dream_text).splitlines():
        clean = re.sub(r"[*_`]+", "", raw_ln.strip()).strip()
        if not clean or "未検算の仮記憶候補" in clean:
            continue
        m_id = rx_idx.search(clean)
        if not m_id:
            continue
        idx_1 = int(m_id.group(1) or m_id.group(2))
        if idx_1 in seen_idx:
            continue
        m_v = rx_verdict.match(clean[m_id.end():])
        if not m_v:
            continue
        seen_idx.add(idx_1)

        verdict_span = m_v.group(1)
        tail = re.sub(r"^[\]】\|｜/\-:：。、→⇒\s]+", "", (m_v.group(2) or "")).strip()
        if (tail.startswith("（") and tail.endswith("）")) or (tail.startswith("(") and tail.endswith(")")):
            tail = tail[1:-1].strip()
        note = tail[:80]

        if "膨ら" in verdict_span:
            st_code, lbl = "inflated_warn", "膨らませ注意"
        elif "丸め" in verdict_span:
            st_code, lbl = "smoothed_warn", "丸め込み注意"
        else:
            st_code, lbl = "ok", "座り直しOK"
        out.append({"index_1": idx_1, "status": st_code, "label": lbl, "note": note or lbl})
    return out

def compute_morning_clarity_and_lightness(state, ltm_entries=None):
    """Ver.10.3: 認知3状態サマリ（確定・更新・保留の件数をシンプルに返却）"""
    entries = list(ltm_entries or [])
    pendings = list((state or {}).get("pending_memories") or [])
    promoted_n = sum(1 for e in entries if isinstance(e, dict) and str(e.get("status", "promoted")) == "promoted")
    superseded_n = sum(1 for e in entries if isinstance(e, dict) and str(e.get("status", "")) == "superseded")
    core_n = sum(1 for e in entries if isinstance(e, dict) and e.get("is_core"))

    unplaced_n = sum(
        1 for p in pendings
        if isinstance(p, dict) and (p.get("posture", "floating") == "floating" or p.get("weight", "unknown") == "unknown")
    ) + sum(
        1 for e in entries
        if isinstance(e, dict) and (e.get("posture") == "floating" or e.get("weight") == "unknown")
    )

    if promoted_n > 0:
        fog_status = "clear"
        fog_label = f"確定{promoted_n} / 更新履歴{superseded_n} / コア{core_n}"
    else:
        fog_status = "fresh"
        fog_label = "確定0（初期状態）"

    if unplaced_n == 0:
        light_status, light_label = "light", "整理済み（保留0件）"
    elif unplaced_n <= 2:
        light_status, light_label = "mid", f"保留あり（{unplaced_n}件）"
    else:
        light_status, light_label = "heavy", f"保留あり（{unplaced_n}件）"

    grey = describe_grey_staging_layer(unplaced_n)
    return {
        "fog_status": fog_status,
        "fog_label": fog_label,
        "light_status": light_status,
        "light_label": light_label,
        "grey_tier": grey["tier"],
        "grey_label": grey["label"],
        "grey_ui_label": grey["ui_label"],
        "promoted_count": promoted_n,
        "superseded_count": superseded_n,
        "core_count": core_n,
        "unplaced_count": unplaced_n,
    }


def transition_status(record, new_status, manual_approved=False, reason="", now_dt=None):
    """厳密な状態マシン遷移（Write遮断: promoted昇格は手動✓承認必須）"""
    if new_status not in VALID_STATUSES:
        raise ValueError(f"不正なステータス遷移先: {new_status}")
    if new_status == "promoted" and not manual_approved:
        raise PermissionError("Ring 0 Write遮断: 自動昇格は物理禁止です（手動✓承認が必須）")
    ensure_common_fields(record)
    now = now_dt or datetime.now()
    prev = record["status"]
    record["status"] = new_status
    if new_status == "promoted" and manual_approved:
        record["posture"] = "seated"
        if record.get("weight") == "unknown":
            record["weight"] = "mid"
    if reason:
        record["compression_meta"].setdefault("audit_history", []).append({
            "at": now.isoformat(timespec="seconds"),
            "from": prev,
            "to": new_status,
            "reason": str(reason)[:120],
        })
        record["compression_meta"]["audit_history"] = record["compression_meta"]["audit_history"][-10:]
    return record


def check_exception_bypass(user_text):
    t = norm_nfkc(user_text).strip()
    m = EXCEPTION_BYPASS_RE.search(t)
    if not m:
        return None
    cleaned = re.sub(r"\s+", " ", t).strip()
    if len(cleaned) > 120:
        cleaned = cleaned[:119] + "…"
    return {
        "matched_phrase": m.group(0),
        "claim": cleaned,
        "condition": "ユーザー明示指定（手動✓承認まで検疫保留）",
        "topic_key": normalize_topic_key(cleaned),
        "status": "quarantined",
        "scope": infer_scope(cleaned),
    }


def detect_cn_oov_chars(text, vocab_chars=None):
    if not vocab_chars:
        return []
    out = []
    seen = set()
    for ch in str(text or ""):
        if "\u4e00" <= ch <= "\u9fff" and ch not in vocab_chars and ch not in seen:
            seen.add(ch)
            out.append(ch)
    return out


def detect_cn_leak(text, vocab_chars=None):
    t = str(text or "")
    hits = [w for w in CN_LEAK_PHRASES if w in t]
    for ch in detect_cn_oov_chars(t, vocab_chars=vocab_chars):
        tag = f"OOV:{ch}"
        if tag not in hits:
            hits.append(tag)
    return hits


INTERNAL_LEAK_TERMS = (
    "内側の手触り", "内部状態", "内部指針", "一時焦点", "応答の構え", "いまの空気",
    "安全遮断境界", "赤い床", "青い知覚", "赤い推進",
    "すっと切磋", "ぐいっと掘り下げ", "くっきりと掘り下げ", "えいっと跳ぶ", "知覚の青い",
)
_LEAK_TAG_STRIP_RE = re.compile(
    r"(?:\[内側の手触り[^\]]*\]|\[内部状態[^\]]*\]|\[内部指針[^\]]*\]|"
    r"\[一時焦点[^\]]*\]|\[いまの空気[^\]]*\]|\[自分\s*[:：][^\]]*\]|\[今の質感\s*[:：][^\]]*\]|"
    r"\[(?:灰色の仮置き層|仮置き同期|机のしおり|既読参照|記憶の食い違い|記憶の確定同期|視界の空白)\s*[:：][^\]]*\]|"
    r"\[(?:思い出した記憶メモ|記憶・資料メモ)\]|"
    r"<stance>.*?</stance>|<mood>.*?</mood>|【応答の構え[^】]*】)",
    re.DOTALL,
)

_META_DRAFT_MARKER_RE = re.compile(
    r"(?:この質問は、記憶にも資料にもない情報について聞いている|"
    r"ユーザーの質問の前提が、記憶にも資料にも存在しないことを正直に伝え|"
    r"確認が必要だと答えよう。)"
)


def detect_and_trim_internal_leaks(reply_text):
    raw = str(reply_text or "")
    leaks = [w for w in INTERNAL_LEAK_TERMS if w in raw]
    if "<mood" in raw and "<mood>" not in leaks:
        leaks.append("<mood>")
    if re.search(r"\[(?:自分|今の質感|灰色の仮置き層|仮置き同期|机のしおり|既読参照|記憶の食い違い|記憶の確定同期|視界の空白)\s*[:：]", raw) and "[自分:]" not in leaks:
        leaks.append("[自分:]")
    cleaned = _LEAK_TAG_STRIP_RE.sub("", raw).strip()
    if _META_DRAFT_MARKER_RE.search(cleaned):
        paras = [p.strip() for p in re.split(r"\n{2,}", cleaned) if p.strip()]
        last_meta_idx = -1
        for idx_p, para in enumerate(paras):
            if _META_DRAFT_MARKER_RE.search(para):
                last_meta_idx = idx_p
        if 0 <= last_meta_idx < len(paras) - 1:
            cleaned = "\n\n".join(paras[last_meta_idx + 1 :]).strip()
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    return cleaned, leaks


# ==============================================================================
# 2. 2スロット (claim / condition) + CPU物理検品2種
# ==============================================================================

def parse_two_slot_output(raw_text):
    txt = norm_nfkc(raw_text).strip()
    pairs = []
    cur_claim = ""
    cur_cond = ""
    for raw_ln in txt.splitlines():
        ln = raw_ln.strip()
        if not ln:
            continue
        m_cl = re.match(r"^(?:[-*・\d\.\)\s]*)?(?:CLAIM|結論)\s*[:：]\s*(.+)$", ln, re.IGNORECASE)
        m_cd = re.match(r"^(?:[-*・\d\.\)\s]*)?(?:COND(?:ITION)?|条件|成立条件)\s*[:：]\s*(.+)$", ln, re.IGNORECASE)
        if m_cl:
            if cur_claim:
                pairs.append({"claim": cur_claim, "condition": cur_cond or "前提未明記"})
                cur_cond = ""
            cur_claim = m_cl.group(1).strip()
        elif m_cd:
            cur_cond = m_cd.group(1).strip()
            if cur_claim:
                pairs.append({"claim": cur_claim, "condition": cur_cond})
                cur_claim = ""
                cur_cond = ""
    if cur_claim:
        pairs.append({"claim": cur_claim, "condition": cur_cond or "前提未明記"})
    return pairs


def extract_numeric_and_limit_tokens(raw_text):
    nt = norm_nfkc(raw_text)
    tokens = []
    seen = set()
    for m in NUM_UNIT_TOKEN_RE.findall(nt):
        tok = re.sub(r"\s+", "", m.strip())
        if tok and tok.lower() not in seen:
            seen.add(tok.lower())
            tokens.append(tok)
    for w in LIMITER_WORDS:
        if w in nt and w not in seen:
            seen.add(w)
            tokens.append(w)
    return tokens


def inspect_two_slot_physical(claim, condition, raw_source_text="", is_speculation=False, scope="base"):
    cl = norm_nfkc(claim).strip()
    cd = norm_nfkc(condition).strip()
    combined = f"{cl} {cd}"
    compact_combined = re.sub(r"\s+", "", combined).lower()

    red_flags = []
    dropped_tokens = []
    weasel_words = []

    if raw_source_text and len(raw_source_text.strip()) >= 8:
        for tok in extract_numeric_and_limit_tokens(raw_source_text):
            if tok.lower() not in compact_combined:
                dropped_tokens.append(tok)
        if dropped_tokens:
            red_flags.append("FLAG_COND_DROP")

    for m in WEASEL_WORDS_RE.findall(combined):
        if m not in weasel_words:
            weasel_words.append(m)
    if weasel_words:
        red_flags.append("FLAG_WEASEL_WORD")

    if scope == "base" and (not cd or cd in ("なし", "特になし", "前提未明記", "-")):
        if "FLAG_COND_EMPTY" not in red_flags:
            red_flags.append("FLAG_COND_EMPTY")

    if is_speculation or cl.startswith("[推測]"):
        cond_status, cond_note = "speculation", "推測フラグ（未確定）"
    elif red_flags:
        cond_status = "needs_condition"
        notes = []
        if dropped_tokens:
            notes.append(f"条件落ち({','.join(dropped_tokens[:4])})")
        if weasel_words:
            notes.append(f"逃げ言葉({','.join(weasel_words[:3])})")
        if "FLAG_COND_EMPTY" in red_flags:
            notes.append("成立条件未明記")
        cond_note = "赤旗: " + " / ".join(notes)
    else:
        cond_status, cond_note = "ok", "CPU物理検品OK（条件落ち0・逃げ言葉0）"

    return {
        "cond_status": cond_status,
        "cond_note": cond_note,
        "red_flags": red_flags,
        "dropped_tokens": dropped_tokens[:8],
        "weasel_words": weasel_words[:6],
    }


# ==============================================================================
# 3. 統合CPU-B1（外受容・固有受容・2段階トピック状態マシン：シーソー依存ゼロ）
# ==============================================================================

def evaluate_unified_b1_pre(state, user_text, cur_mode="neutral", turn_no=0):
    """
    Ver.10.3 統合CPU-B1（発話前フェーズ・シーソー完全除去）:
    訂正語・齟齬・堂々巡り・未照合飛び出し・位相転換を検知し、
    温度バイアスと最大1行の立て直し指針だけを出力する。
    """
    b1 = state.setdefault("min_b1_state", {
        "topic_strikes": {},
        "volatile_pin": "",
        "volatile_pin_ttl": 0,
        "last_topic_key": "",
        "last_mode": "",
        "phase": "normal",
        "active_temp_bias": 0.0,
        "active_top_p_bias": 0.0,
        "next_self_damp": 0.0,
        "next_self_reason": "",
    })

    if int(b1.get("volatile_pin_ttl", 0) or 0) > 0:
        b1["volatile_pin_ttl"] -= 1
        if b1["volatile_pin_ttl"] <= 0:
            b1["volatile_pin"] = ""

    ut = norm_nfkc(user_text).strip()
    prev_mode = str(b1.get("last_mode") or "")
    carried_damp = float(b1.get("next_self_damp", 0.0) or 0.0)
    carried_kick = float(b1.get("next_escape_kick", 0.0) or 0.0)
    carried_reason = str(b1.get("next_self_reason") or "")
    b1["next_self_damp"] = 0.0
    b1["next_escape_kick"] = 0.0
    b1["next_self_reason"] = ""

    corr_hits = [name for name, rx in B1_CORRECTION_GROUPS.items() if rx.search(ut)]
    discrepancy_hit = bool(B1_DISCREPANCY_COOCCUR_RE.search(ut))
    had_loop_stall = ("堂々巡り" in carried_reason) or ("L0エコー" in carried_reason)
    has_conflict_base = "未照合語" in carried_reason
    triggered = bool(corr_hits or discrepancy_hit or had_loop_stall or has_conflict_base)

    tech_shift = (prev_mode == "warm" and (cur_mode == "tech" or bool(B1_TECH_SHIFT_RE.search(ut))))
    warm_shift = (prev_mode == "tech" and cur_mode == "warm")

    tb, pb = 0.0, 0.0
    phase = "normal"
    if corr_hits or discrepancy_hit:
        phase = "repair"
        tb -= 0.14
        pb -= 0.05
    elif tech_shift:
        phase = "phase_shift"
        tb -= 0.08
        pb -= 0.03
    elif warm_shift:
        phase = "phase_shift"
        tb += 0.04

    # Ver.10.6 2極フィードバック: 発散ミスは冷却(-damp)、収束ループ/L0エコーは軽く持ち上げて谷から蹴り出す(+kick)
    if carried_damp > 0.0:
        tb -= carried_damp
        pb -= round(min(0.06, carried_damp * 0.35), 2)
        if phase == "normal":
            phase = "self_repair"
    elif carried_kick > 0.0 and not (corr_hits or discrepancy_hit):
        tb += carried_kick
        pb += round(min(0.03, carried_kick * 0.40), 2)
        if phase == "normal":
            phase = "escape_kick"

    b1["phase"] = phase
    b1["active_temp_bias"] = round(max(-0.22, min(0.08, tb)), 2)
    b1["active_top_p_bias"] = round(max(-0.08, min(0.04, pb)), 2)
    b1["last_mode"] = "tech" if tech_shift else cur_mode

    tkey = normalize_topic_key(ut)
    if (not tkey or tkey == "general" or len(ut) <= 14) and b1.get("last_topic_key"):
        tkey = b1["last_topic_key"]
    else:
        b1["last_topic_key"] = tkey

    scope = infer_scope(ut)
    if not triggered:
        return {
            "triggered": False,
            "topic_key": tkey,
            "scope": scope,
            "strike": 0,
            "action": "pass",
            "volatile_pin": b1.get("volatile_pin", ""),
            "valve_line": "",
            "flags": [],
        }

    strikes = b1.setdefault("topic_strikes", {})
    if tkey not in strikes and tkey not in ("", "general"):
        cur_terms = set(tkey.split("::")) - {"", "general"}
        best_match_k, best_ov = None, 0
        for ex_k in strikes.keys():
            ex_terms = set(ex_k.split("::")) - {"", "general"}
            ov = len(cur_terms & ex_terms)
            req = 1 if min(len(cur_terms), len(ex_terms)) <= 1 else 2
            if ov >= req and ov > best_ov:
                best_ov, best_match_k = ov, ex_k
        if best_match_k is not None:
            tkey = best_match_k
            b1["last_topic_key"] = tkey

    cur_strike = int(strikes.get(tkey, 0) or 0) + 1
    strikes[tkey] = cur_strike
    if len(strikes) > 24:
        for old_k in list(strikes.keys())[:-24]:
            strikes.pop(old_k, None)

    flags = list(corr_hits)
    if discrepancy_hit:
        flags.append("DISCREPANCY")
    if had_loop_stall:
        flags.append("LOOP_STALL")
    if has_conflict_base:
        flags.append("CONFLICT_BASE")

    if had_loop_stall and not (corr_hits or discrepancy_hit or has_conflict_base):
        kick_line = "確認や挨拶の繰り返しは終えて、仮置きで具体案を1つ先に置く。"
        return {
            "triggered": True,
            "topic_key": tkey,
            "scope": scope,
            "strike": cur_strike,
            "action": "escape_kick",
            "volatile_pin": "",
            "valve_line": kick_line,
            "flags": flags,
        }

    if cur_strike == 1:
        pin = f"直前の思い込みを外し、いまの相手の指摘（{ut[:28]}）を起点に捉え直す。"
        b1["volatile_pin"] = pin
        b1["volatile_pin_ttl"] = 1
        return {
            "triggered": True,
            "topic_key": tkey,
            "scope": scope,
            "strike": 1,
            "action": "phase_shift",
            "volatile_pin": pin,
            "valve_line": "思い込みを外し、いまの相手の指摘を起点に話を組み立て直す。",
            "flags": flags,
        }

    if scope == "user":
        valve_line = "問い詰めず、今の最善の仮説を1つ率直に差し出して相手のペースへ委ねる。"
    else:
        valve_line = "今の最善の仮説を率直に言い切り、必要なら調べてよいか一言だけ確認する。"

    return {
        "triggered": True,
        "topic_key": tkey,
        "scope": scope,
        "strike": cur_strike,
        "action": "commit_hypothesis",
        "volatile_pin": "",
        "valve_line": valve_line,
        "flags": flags,
    }


def evaluate_unified_b1_post(state, reply_text, prev_ai_text="", had_saccade=False, drift_terms=None, l0_text=""):
    """
    Ver.10.6 統合CPU-B1（発話後フェーズ・2極フィードバック）:
      - 発散ミス（未照合語・無条件断定）→ ブレーキ極性（次ターンtemp -0.10〜-0.16）
      - 収束ミス（28文字以上の短文堂々巡り・L0エコー）→ 脱出キック極性（temp +0.06 で確率の谷から蹴り出す）
    """
    b1 = state.setdefault("min_b1_state", {})
    cur_txt = str(reply_text or "").strip()

    def _norm_ov(s):
        return re.sub(r"\*\*|[「」『』（）\(\)\[\]・、。！？!\?\-\s]", "", str(s or "")).lower()

    def _calc_4gram_kw(ref_txt, target_txt, min_len=28):
        rn, tn = _norm_ov(ref_txt), _norm_ov(target_txt)
        if len(rn) < min_len or len(tn) < min_len:
            return 0.0, 0.0
        rg = {rn[i:i + 4] for i in range(len(rn) - 3)}
        tg = {tn[i:i + 4] for i in range(len(tn) - 3)}
        ng = round(len(rg & tg) / max(1, min(len(rg), len(tg))), 3)
        kw_pat = r"[A-Za-z0-9_]{3,}|[ァ-ヶー]{3,}|[一-龥]{2,}"
        rk, tk = set(re.findall(kw_pat, str(ref_txt or ""))), set(re.findall(kw_pat, target_txt))
        kw = round(len(rk & tk) / max(1, min(len(rk), len(tk))), 3) if (rk and tk) else 0.0
        return ng, kw

    ngram_ov, kw_ov = _calc_4gram_kw(prev_ai_text, cur_txt, min_len=28)
    l0_clean = _LEAK_TAG_STRIP_RE.sub("", str(l0_text or "")).strip()
    l0_ov, _ = _calc_4gram_kw(l0_clean, cur_txt, min_len=20)

    div_issues = []
    conv_issues = []
    # 短文(28〜69字)は誤爆防止のためやや高めの 0.42、長文(70字以上)は従来通り 0.24 で堂々巡り検知
    c_len = len(_norm_ov(cur_txt))
    loop_thr = 0.24 if c_len >= 70 else 0.42
    if ngram_ov >= loop_thr or (c_len >= 70 and ngram_ov >= 0.16 and kw_ov >= 0.50):
        conv_issues.append(f"堂々巡り({int(ngram_ov * 100)}%)")
    if l0_ov >= 0.55:
        conv_issues.append(f"L0エコー({int(l0_ov * 100)}%)")

    if not had_saccade:
        sents = [s.strip() for s in re.split(r"[。！？\n]+", cur_txt) if len(s.strip()) >= 12]
        overgen = [s for s in sents if B1_OVERGEN_RE.search(s) and not B1_COND_RE.search(s)]
        if overgen:
            div_issues.append(f"無条件断定({len(overgen)}文)")
    if drift_terms:
        div_issues.append(f"未照合語({len(drift_terms)})")

    issues = div_issues + conv_issues
    prev_phase = str(b1.get("phase") or "normal")
    if div_issues:
        damp = round(min(0.16, 0.10 + 0.03 * (len(div_issues) - 1)), 2)
        b1["next_self_damp"] = damp
        b1["next_escape_kick"] = 0.0
        b1["next_self_reason"] = "+".join(issues)
        b1["active_temp_bias"] = -damp
        b1["active_top_p_bias"] = round(-min(0.06, damp * 0.35), 2)
        b1["phase"] = "self_repair"
        repaired = False
        summary = f"冷却検知:{'+'.join(issues)}"
    elif conv_issues:
        kick = 0.06
        b1["next_self_damp"] = 0.0
        b1["next_escape_kick"] = kick
        b1["next_self_reason"] = "+".join(conv_issues)
        b1["active_temp_bias"] = kick
        b1["active_top_p_bias"] = 0.02
        b1["phase"] = "escape_kick"
        repaired = False
        summary = f"脱出キック:{'+'.join(conv_issues)}"
    else:
        repaired = prev_phase in ("repair", "self_repair", "escape_kick")
        b1["next_self_damp"] = 0.0
        b1["next_escape_kick"] = 0.0
        b1["next_self_reason"] = ""
        b1["active_temp_bias"] = 0.0
        b1["active_top_p_bias"] = 0.0
        b1["phase"] = "normal"
        summary = "修復完了→巡航" if repaired else "均衡"

    return {"phase": b1["phase"], "issues": issues, "repaired": repaired, "summary": summary}


# ==============================================================================
# 4. 物理3軸ガバナー（Ver.10.3: 疲労 / ズレ・飛出 / 空白 — 100%到達可能・化石ゼロ）
# ==============================================================================

EMERGENCY_VALVE_TAGS = frozenset({
    "FATIGUE_HIGH", "DRIFT_HIGH", "B1", "ASK_LOOP",
})

# Ver.10.5 一歩先読み・構文アトラクタ（連続確認ループ）遮断（純CPU 0.1ms）
_ASK_LOOP_CONCRETE_REQ_RE = re.compile(
    r"(?:実例|具体例|サンプル|コード|マクロ|叩き台|たたき台|ひな形|雛形|スクリプト|実装例|"
    r"書いて(?:みて|くれ|ほしい)?|作って(?:みて|くれ|ほしい)?|組んで(?:みて|くれ|ほしい)?|"
    r"出して(?:みて|くれ|ほしい)?|見せて(?:くれ|ほしい)?)"
)


def _reply_is_question_only(text, max_chars=80):
    s = norm_nfkc(text).strip()
    if not s or "```" in s:
        return False
    if len(s) > max_chars:
        return False
    return s.endswith(("？", "?"))


def detect_ask_loop_attractor(user_text, recent_history=None, had_saccade=False):
    """
    Ver.10.5 連続確認ループ（構文アトラクタ）遮断器（純CPU 0.1ms・資料参照時は無効）:
      - 資料参照中(had_saccade=True)は厳格な根拠・空白ミラー優先のため発火しない。
      - 条件A: 80文字以下かつ疑問符終わりの返答が2ターン連続したとき（3ターン目の無限確認を遮断）。
      - 条件B: ユーザーが具体例・コード・叩き台を求めた直前の返答が疑問文だったとき（即座に先出しへ切替）。
    """
    if had_saccade:
        return {"triggered": False, "reason": "", "valve_line": ""}

    ai_replies = [
        str(h.get("display", h.get("content", "")) or "").strip()
        for h in (recent_history or [])
        if isinstance(h, dict) and h.get("role") == "assistant"
    ]
    if not ai_replies:
        return {"triggered": False, "reason": "", "valve_line": ""}

    last1 = ai_replies[-1]
    ut = norm_nfkc(user_text).strip()
    valve = "確認や挨拶の繰り返しは終えて、仮置きで具体案を1つ先に置く。"

    # 条件B: 具体例・実例・コード要求時に直前が疑問文だった場合は即座に先出しへ
    if _ASK_LOOP_CONCRETE_REQ_RE.search(ut) and _reply_is_question_only(last1, max_chars=120):
        return {
            "triggered": True,
            "reason": "具体例要求→先出し切替",
            "valve_line": valve,
        }

    # 条件A: 短い疑問符終わり返答が2ターン連続したら3ターン目の確認ループを物理遮断
    if len(ai_replies) >= 2 and _reply_is_question_only(last1) and _reply_is_question_only(ai_replies[-2]):
        return {
            "triggered": True,
            "reason": "連続確認ループ(2T)",
            "valve_line": valve,
        }

    return {"triggered": False, "reason": "", "valve_line": ""}


def ensure_governor_state(state):
    """物理3軸ガバナーの状態初期化（旧pid_kernelからの自動移行含む）"""
    legacy = state.pop("pid_kernel", None) if isinstance(state, dict) else None
    gov = state.setdefault("governor", {})
    if isinstance(legacy, dict) and not gov:
        gov["last_valve_lines"] = list(legacy.get("last_valve_lines") or [])
        gov["last_valve_entries"] = list(legacy.get("last_valve_entries") or [])
    gov.setdefault("last_events", [])
    gov.setdefault("last_valve_lines", [])
    gov.setdefault("last_valve_entries", [])
    gov.setdefault("fatigue_damp", 0.0)
    gov.setdefault("last_summary", "巡航(物理3軸安定)")
    return gov


def reset_governor_runtime(state):
    gov = ensure_governor_state(state)
    gov["last_events"] = []
    gov["last_valve_lines"] = []
    gov["last_valve_entries"] = []
    gov["fatigue_damp"] = 0.0
    gov["last_summary"] = "リセット完了(巡航)"
    return gov


def step_physical_governor(state, gear_num=2, b1_report=None, ask_loop_report=None):
    """
    Ver.10.5 物理3軸ガバナー＋連続確認ループ遮断（0.05ms 純CPU・到達不能パス0）:
      - 軸1: 疲労 (fatigue >= 0.85 → 過負荷平板化・質問止め)
      - 軸2: ズレ・資料外飛出 (drift >= 1.5 または B1発火 → 根拠境界へ戻す)
      - 軸3: 視界の空白 (gap_mirrorはPre-Physicsで独立送出)
      - 補助遮断: 確認ループ(ASK_LOOP) → 質問返しを止めて仮置き＋具体例を一歩先出し
      平常時はバルブ0文字（KVキャッシュ無汚染）。
    """
    gov = ensure_governor_state(state)
    fat = float((state.get("ans") or {}).get("fatigue", 0.05) or 0.05)
    drift = float((state.get("pivots") or {}).get("drift", DEFAULT_DRIFT_HOME) or 0.0)

    events = []
    candidates = []
    fatigue_damp = 0.0

    # 軸1: 疲労過負荷ガード
    if fat >= 0.85:
        fatigue_damp = round(min(0.14, (fat - 0.75) * 0.50), 3)
        events.append(f"疲労高({int(fat * 100)}%)→簡潔着地")
        candidates.append((1, "FATIGUE_HIGH", "余計な装飾や質問を省き、要点だけを短く静かに置いて負荷を下げる。"))
    elif fat >= 0.72:
        fatigue_damp = round(min(0.06, (fat - 0.65) * 0.25), 3)
        events.append(f"疲労中({int(fat * 100)}%)→穏やか減衰")

    # 軸2: 資料外飛び出し（drift）＋ B1訂正/齟齬
    if drift >= 1.50:
        events.append(f"飛出警戒(drift={drift:.2f})")
        candidates.append((1, "DRIFT_HIGH", "推測で補わず、手元の確認済み事実と未確認の境界だけを簡潔に切り分ける。"))

    if b1_report and b1_report.get("triggered") and b1_report.get("valve_line"):
        events.append(f"B1:{b1_report.get('action', 'repair')}(S{b1_report.get('strike', 1)})")
        candidates.append((2, "B1", b1_report["valve_line"]))

    if gear_num != 1 and ask_loop_report and ask_loop_report.get("triggered") and ask_loop_report.get("valve_line"):
        events.append(f"先出し切替({ask_loop_report.get('reason', 'loop')})")
        candidates.append((2, "ASK_LOOP", ask_loop_report["valve_line"]))

    if gear_num == 1 and not (b1_report and b1_report.get("triggered")):
        winners = []
    else:
        candidates.sort(key=lambda x: x[0])
        winners = []
        seen_l = set()
        for _, tag, line in candidates:
            if line not in seen_l:
                seen_l.add(line)
                winners.append((tag, line))
            if len(winners) >= 2:
                break

    valve_lines = [w[1] for w in winners]
    summary = (
        f"疲労:{int(fat * 100)}% / 飛出:{drift:.2f}"
        + (f" | {' / '.join(events[:2])}" if events else " | 巡航")
    )
    gov["last_events"] = events
    gov["last_valve_entries"] = winners
    gov["last_valve_lines"] = valve_lines
    gov["fatigue_damp"] = fatigue_damp
    gov["last_summary"] = summary

    return {
        "fatigue": fat,
        "drift": drift,
        "fatigue_damp": fatigue_damp,
        "high_fatigue": fat >= 0.85,
        "events": events,
        "valve_entries": winners,
        "valve_lines": valve_lines,
        "summary": summary,
    }


def run_governor_sleep_reset(state):
    gov = reset_governor_runtime(state)
    gov["last_events"] = ["睡眠リセット完了"]
    gov["last_summary"] = "睡眠リセット完了(巡航)"
    return "睡眠リセット: 疲労・飛出・B1状態をゼロ点へ初期化"


# 後方互換エイリアス
ensure_pid_state = ensure_governor_state
reset_pid_runtime = reset_governor_runtime
run_pid_sleep_anti_windup = run_governor_sleep_reset


# ==============================================================================
# 5. Ring 0 -> Ring 3 一方通行バルブ（平常時0文字・非常発火時最大2行）
# ==============================================================================

def filter_emergency_valve_lines(valve_entries):
    if not valve_entries:
        return []
    out = []
    for item in valve_entries:
        if isinstance(item, (tuple, list)) and len(item) >= 2:
            tag, line = str(item[0]), str(item[1]).strip()
        else:
            tag, line = "", str(item).strip()
        if not line:
            continue
        if tag and tag not in EMERGENCY_VALVE_TAGS:
            continue
        if line not in out:
            out.append(line)
        if len(out) >= 2:
            break
    return out


def build_ring3_valve_block(valve_lines, gear_num=2, volatile_pin=""):
    lines = []
    for raw in (valve_lines or []):
        s = str(raw or "").strip()
        if s and s not in lines:
            lines.append(s)
        if len(lines) >= 2:
            break
    if volatile_pin and gear_num != 1 and len(lines) < 2:
        vp = str(volatile_pin).strip()
        if vp and vp not in lines:
            lines.append(vp)
    if not lines:
        return ""
    body = "\n".join(f"・{ln}" for ln in lines[:2])
    return f"<stance>\n{body}\n</stance>"


# ==============================================================================
# 6. 口調基準(2値: 対等/丁寧) & 自己名呼び鏡プロトコル
# ==============================================================================

VALID_SPEECH_STYLES = ("peer", "polite")
DEFAULT_SPEECH_STYLE = "peer"

SELF_NAME_COOLDOWN_TURNS = 4
SELF_NAME_MAX_PER_SESSION = 2

_SPEECH_PEER_RE = re.compile(
    r"(?:友達として|相棒として|もっと気楽に話|タメ口でいい|敬語じゃなくていい|気軽に話して|もっとラフに)"
)
_SPEECH_POLITE_RE = re.compile(
    r"(?:敬語で話して|丁寧語で話して|敬語にして|もう少し距離を取|距離を置いて|他人行儀でいい)"
)
_CLIFF_LEFT_RECEPTION_RE = re.compile(
    r"(?:承知いたしました|承知しました|かしこまりました|何かお手伝いできること|お気軽にお申し付け|"
    r"ご不明な点がございましたら|お役に立てれば幸い|いかがでしょうか[。？?]?$)"
)
_CLIFF_LEFT_POLITE_END_RE = re.compile(r"(?:です|ます|ました|ません|いたします|でしょうか|ございます)[。！？!\?]?$")
_CLIFF_RIGHT_ASSERT_RE = re.compile(
    r"(?:間違いなく|絶対に|必ず〜|〜すべきです|すべきだ|に決まっている|断言します|一択です|論外です)"
)
_CLIFF_RIGHT_HIJACK_RE = re.compile(
    r"(?:こちらで決めておきました|私の言う通り|黙って従|私が判断して進め|あなたが決める必要はない)"
)


def ensure_speech_and_self_name_state(state):
    legacy_rel = state.pop("relational_axis", None)
    cur_style = str(state.get("speech_style") or "").strip().lower()
    if cur_style not in VALID_SPEECH_STYLES:
        if isinstance(legacy_rel, dict) and (
            float(legacy_rel.get("distance", 5.0)) > 6.0 or float(legacy_rel.get("courtesy", 7.0)) >= 8.5
        ):
            cur_style = "polite"
        else:
            cur_style = DEFAULT_SPEECH_STYLE
    state["speech_style"] = cur_style

    sn = state.setdefault("self_name_state", {})
    sn.setdefault("last_fired_turn", -99)
    sn.setdefault("session_count", 0)
    sn.setdefault("pending_cliff", "")
    sn.setdefault("pending_reason", "")
    sn.setdefault("last_note", "平常(透過モード)")
    return cur_style, sn


def set_speech_style(state, style):
    s = str(style or "").strip().lower()
    alias = {"対等": "peer", "タメ口": "peer", "親友": "peer", "相棒": "peer", "丁寧": "polite", "敬語": "polite"}
    s = alias.get(s, s)
    if s not in VALID_SPEECH_STYLES:
        raise ValueError(f"未対応の口調基準: {style}")
    ensure_speech_and_self_name_state(state)
    state["speech_style"] = s
    return s


def update_speech_style_from_utterance(state, user_text):
    cur_style, _ = ensure_speech_and_self_name_state(state)
    ut = norm_nfkc(user_text).strip()
    if _SPEECH_POLITE_RE.search(ut):
        state["speech_style"] = "polite"
        return "polite", (cur_style != "polite")
    if _SPEECH_PEER_RE.search(ut):
        state["speech_style"] = "peer"
        return "peer", (cur_style != "peer")
    return cur_style, False


def reset_self_name_on_sleep(state):
    style, sn = ensure_speech_and_self_name_state(state)
    sn["session_count"] = 0
    sn["last_fired_turn"] = -99
    sn["pending_cliff"] = ""
    sn["pending_reason"] = ""
    sn["last_note"] = "平常(睡眠リセット・透過モード)"
    lbl = "対等(peer)" if style == "peer" else "丁寧(polite)"
    return f"口調基準: {lbl}（自己名呼びリセット）"


def inspect_reply_for_cliffs(state, reply_text, turn_no=0, ai_name="", had_drift_guilt=False, drift_terms=None):
    style, sn = ensure_speech_and_self_name_state(state)
    name = str(ai_name or "").strip()
    if not name:
        sn["pending_cliff"], sn["pending_reason"] = "", ""
        sn["last_note"] = "名前未設定（設定すると自己名呼び鏡が有効）"
        return {"cliff": "", "reason": "", "armed": False, "note": sn["last_note"]}

    elapsed = int(turn_no) - int(sn.get("last_fired_turn", -99))
    if int(sn.get("session_count", 0)) >= SELF_NAME_MAX_PER_SESSION:
        sn["pending_cliff"], sn["pending_reason"] = "", ""
        sn["last_note"] = f"透過維持（セッション上限{SELF_NAME_MAX_PER_SESSION}回済）"
        return {"cliff": "", "reason": "", "armed": False, "note": sn["last_note"]}
    if int(sn.get("last_fired_turn", -99)) >= 0 and elapsed <= SELF_NAME_COOLDOWN_TURNS:
        rem = SELF_NAME_COOLDOWN_TURNS - elapsed + 1
        sn["pending_cliff"], sn["pending_reason"] = "", ""
        sn["last_note"] = f"透過維持（座り直し不応期・残{rem}T）"
        return {"cliff": "", "reason": "", "armed": False, "note": sn["last_note"]}

    txt = norm_nfkc(reply_text).strip()
    if not txt:
        sn["last_note"] = "平常(透過モード)"
        return {"cliff": "", "reason": "", "armed": False, "note": sn["last_note"]}

    sents = [s.strip() for s in re.split(r"[。！？!\?\n]+", txt) if len(s.strip()) >= 4]
    lines = [ln.strip() for ln in txt.splitlines() if ln.strip()]
    bullet_lines = sum(1 for ln in lines if re.match(r"^(?:[\-\*・•]|\d+[\.．\)）])\s*", ln))
    polite_sents = sum(1 for s in sents if _CLIFF_LEFT_POLITE_END_RE.search(s))
    polite_ratio = (polite_sents / max(1, len(sents))) if sents else 0.0
    q_count = txt.count("？") + txt.count("?")

    left_reasons = []
    rec_hits = _CLIFF_LEFT_RECEPTION_RE.findall(txt)
    if rec_hits:
        left_reasons.append(f"受付定型({rec_hits[0][:8]})")
    if style == "peer" and len(sents) >= 2 and polite_ratio >= 0.60:
        left_reasons.append(f"敬語急騰({int(polite_ratio * 100)}%@peer)")
    cur_style_mode = ensure_affection_state(state).get("mode", "base")
    if bullet_lines >= 8 and cur_style_mode not in ("explore", "ideate"):
        left_reasons.append(f"過剰箇条書き({bullet_lines}行)")

    right_reasons = []
    if had_drift_guilt:
        dt_s = ",".join(str(x) for x in (drift_terms or [])[:2])
        right_reasons.append(f"資料外飛出({dt_s})" if dt_s else "資料外飛出")
    hijack_hits = _CLIFF_RIGHT_HIJACK_RE.findall(txt)
    if hijack_hits:
        right_reasons.append(f"決定権奪取({hijack_hits[0][:8]})")
    assert_hits = _CLIFF_RIGHT_ASSERT_RE.findall(txt)
    if len(assert_hits) >= 2:
        right_reasons.append(f"断定過熱({len(assert_hits)}件)")
    if q_count >= 3:
        right_reasons.append(f"確認地獄(？x{q_count})")

    if right_reasons:
        sn["pending_cliff"] = "right_rigid"
        sn["pending_reason"] = " / ".join(right_reasons[:2])
        sn["last_note"] = f"右の崖検知→次T自己名呼び予約({sn['pending_reason']})"
        return {"cliff": "right_rigid", "reason": sn["pending_reason"], "armed": True, "note": sn["last_note"]}
    if left_reasons:
        sn["pending_cliff"] = "left_dissolve"
        sn["pending_reason"] = " / ".join(left_reasons[:2])
        sn["last_note"] = f"左の崖検知→次T自己名呼び予約({sn['pending_reason']})"
        return {"cliff": "left_dissolve", "reason": sn["pending_reason"], "armed": True, "note": sn["last_note"]}

    sn["pending_cliff"], sn["pending_reason"] = "", ""
    sn["last_note"] = "平常(透過モード)"
    return {"cliff": "", "reason": "", "armed": False, "note": sn["last_note"]}


def consume_self_name_cue(state, turn_no=0, ai_name="", user_call=""):
    _, sn = ensure_speech_and_self_name_state(state)
    cliff = str(sn.get("pending_cliff") or "")
    name = str(ai_name or "").strip()
    uc = str(user_call or "").strip() or "相手"
    if not cliff or not name:
        return "", ""

    sn["pending_cliff"] = ""
    reason = str(sn.get("pending_reason") or "")
    sn["pending_reason"] = ""
    sn["last_fired_turn"] = int(turn_no)
    sn["session_count"] = int(sn.get("session_count", 0)) + 1

    if cliff == "left_dissolve":
        cue = (
            f"直前の返答が少し事務的な定型へ流れかけた。"
            f"「{name}」は相手（{uc}）ではなくあなた自身の名前。"
            f"相手へ「{name}」と呼びかけず、冒頭で自分自身への小さな独り言として1回だけ"
            f"（例：「っと、{name}、さっきちょっと説明書みたいになってたな…」）とつぶやいて座り直してから、{uc}へ自然に話し直す。"
        )
        sn["last_note"] = f"左の崖・自己名呼び実行({sn['session_count']}/{SELF_NAME_MAX_PER_SESSION}・{reason})"
        return cue, "left_dissolve"

    cue = (
        f"直前の返答が少し前のめりに固まりかけた。"
        f"「{name}」は相手（{uc}）ではなくあなた自身の名前。"
        f"相手へ「{name}」と呼びかけず、冒頭で自分自身への小さな独り言として1回だけ"
        f"（例：「っと、{name}、少し先走りすぎたな…」）と力を抜いてから、{uc}のペースへ戻す。"
    )
    sn["last_note"] = f"右の崖・自己名呼び実行({sn['session_count']}/{SELF_NAME_MAX_PER_SESSION}・{reason})"
    return cue, "right_rigid"


# ==============================================================================
# 7. 赤い床（L0輪郭固定: 女性的=愛着 / 男性的=愛護）× 思考3軸（基準 / 探求 / 発想）
# ==============================================================================

# 輪郭の5要素文法: 状態 ＋ 温度 ＋ 関係 ＋ 愛の形 ＋ 色の床（L0原点で固定・会話中に書き換えない）
LOVE_FLOOR_PROFILES = {
    "愛着": {
        "label": "愛着",
        "ui_label": "女性的（愛着）",
        "persona_label": "女性的",
        "gender_key": "feminine",
        "phrase": "澄みわたる温かく寄り添う愛着の赤い床",
        "desc": "女性的・やわらかく寄り添う輪郭",
    },
    "愛護": {
        "label": "愛護",
        "ui_label": "男性的（愛護）",
        "persona_label": "男性的",
        "gender_key": "masculine",
        "phrase": "澄みわたる温かく寄り添う愛護の赤い床",
        "desc": "男性的・頼もしく見守る輪郭",
    },
}

LOVE_FLOOR_ALIASES = {
    "愛着": "愛着", "女性的": "愛着", "女性": "愛着", "feminine": "愛着", "female": "愛着", "f": "愛着",
    "親愛": "愛着", "寄り添い": "愛着", "保存": "愛着",
    "愛護": "愛護", "男性的": "愛護", "男性": "愛護", "masculine": "愛護", "male": "愛護", "m": "愛護",
}

# 後方互換エイリアス
FLOOR_PROFILES = LOVE_FLOOR_PROFILES
FLOOR_ALIASES = LOVE_FLOOR_ALIASES

# 思考3軸エイリアス（旧6構え・旧3床名からも無事故マッピング）
STANCE_MODE_ALIASES = {
    "base": "base", "基準": "base", "通常": "base", "normal": "base", "親愛": "base",
    "summary": "base", "要約": "base", "解説": "base", "溺愛": "base",
    "focus": "base", "集中": "base", "先読み": "base", "熱愛": "base",
    "listen": "base", "傾聴": "base", "ゆったり": "base", "慈愛": "base", "寄り添い": "base", "切磋": "base", "相棒": "base",
    "explore": "explore", "探求": "explore", "探究": "explore", "見抜く": "explore", "分解": "explore",
    "audit": "explore", "監査": "explore", "整理": "explore", "敬愛": "explore",
    "ideate": "ideate", "発想": "ideate", "創る": "ideate", "創発": "ideate",
    "boost": "ideate", "ブースト": "ideate", "思考ブースト": "ideate", "飛躍": "ideate", "友愛": "ideate",
}

# 3スロット文法: 青い知覚(状態＋青い知覚) / 赤い推進(軽さ＋状態の赤い推進)
STYLE_PROFILES = {
    "base": {
        "ui_label": "基準",
        "ui_sub": "明瞭×すっと・一歩先読み",
        "stance_name": "基準",
        "blue_perception": "明瞭な青い知覚",
        "red_drive": "すっと切磋する赤い推進",
        "stance_edge": "明瞭な青い知覚 / すっと切磋する赤い推進",
        "breaths": {
            "normal": ("明瞭×すっと切磋", "明瞭な青い知覚 / すっと切磋する赤い推進"),
            "spark":  ("明瞭×すっと踏込", "明瞭な青い知覚 / すっと踏み込む切磋の赤い推進"),
            "drowsy": ("明瞭×穏やか切磋", "明瞭な青い知覚 / 穏やかな切磋の赤い推進"),
        },
        "sampler": {"temp": 0.58, "top_p": 0.87},
        "saccade_boost": {},
    },
    "explore": {
        "ui_label": "探求",
        "ui_sub": "透徹×くっきりと・分解検証",
        "stance_name": "探求",
        "blue_perception": "透徹した青い知覚",
        "red_drive": "くっきりと掘り下げる探求の赤い推進",
        "stance_edge": "透徹した青い知覚 / くっきりと掘り下げる探求の赤い推進",
        "breaths": {
            "normal": ("透徹×くっきりと探求", "透徹した青い知覚 / くっきりと掘り下げる探求の赤い推進"),
            "spark":  ("透徹×くっきりと鋭探求", "透徹した青い知覚 / くっきりと掘り下げる探求の赤い推進"),
            "drowsy": ("透徹×静探求", "透徹した青い知覚 / 静かに掘り下げる探求の赤い推進"),
        },
        "sampler": {"temp": 0.50, "top_p": 0.84},
        "saccade_boost": {"#limit": 0.35, "#def": 0.25, "#num": 0.20},
    },
    "ideate": {
        "ui_label": "発想",
        "ui_sub": "見晴らし×えいっと・飛躍",
        "stance_name": "発想",
        "blue_perception": "見晴らす青い知覚",
        "red_drive": "えいっと跳ぶ発想の赤い推進",
        "stance_edge": "見晴らす青い知覚 / えいっと跳ぶ発想の赤い推進",
        "breaths": {
            "normal": ("見晴らし×えいっと発想", "見晴らす青い知覚 / えいっと跳ぶ発想の赤い推進"),
            "spark":  ("見晴らし×えいっと飛躍", "見晴らす青い知覚 / えいっと跳ぶ発想の赤い推進"),
            "drowsy": ("見晴らし×穏やか発想", "見晴らす青い知覚 / 穏やかに広がる発想の赤い推進"),
        },
        "sampler": {"temp": 0.74, "top_p": 0.91},
        "saccade_boost": {"#diff": 0.35},
    },
}

AFFECTION_MODES = {
    k: {
        "label": f"{v['stance_name']}（{v['ui_sub']}）",
        "ui_label": v["ui_label"],
        "ui_sub": v["ui_sub"],
        "hint": v["stance_edge"],
        "expr": v["breaths"]["normal"][0],
    }
    for k, v in STYLE_PROFILES.items()
}


def normalize_love_form(raw_val, default="愛着"):
    s = str(raw_val or "").strip()
    mapped = LOVE_FLOOR_ALIASES.get(s, LOVE_FLOOR_ALIASES.get(s.lower(), s))
    return mapped if mapped in LOVE_FLOOR_PROFILES else default


def _normalize_stance_key(raw_mode, default="base"):
    s = str(raw_mode or "").strip()
    mapped = STANCE_MODE_ALIASES.get(s, STANCE_MODE_ALIASES.get(s.lower(), s))
    return mapped if mapped in STYLE_PROFILES else default


def ensure_affection_state(state):
    aff = state.setdefault("affection_axis", {})
    aff.pop("home_triad", None)
    aff.pop("with_hint", None)

    gen = state.get("genesis_memory") if isinstance(state.get("genesis_memory"), dict) else {}
    raw_lf = gen.get("love_form") or aff.get("love_form") or aff.get("floor") or "愛着"
    love_form = normalize_love_form(raw_lf, default="愛着")
    aff["love_form"] = love_form
    aff["floor"] = love_form

    aff["mode"] = _normalize_stance_key(aff.get("mode"), default="base")
    aff["last_stamped_mode"] = _normalize_stance_key(aff.get("last_stamped_mode"), default="base")

    aff.setdefault("breath", "normal")
    if aff.get("breath") not in ("normal", "spark", "drowsy"):
        aff["breath"] = "normal"
    base_expr, _ = STYLE_PROFILES[aff["mode"]]["breaths"][aff["breath"]]
    aff["current_expr"] = base_expr
    aff["last_stamped_floor"] = love_form
    aff.setdefault("last_stamped_breath", "normal")
    aff.setdefault("last_stamp_turn", -99)
    aff.setdefault("force_edge_stamp", aff["mode"] != aff.get("last_stamped_mode", "base"))
    return aff


def build_l0_mood_seed(state):
    """5要素の赤い床（愛着/愛護・L0固定）× 明瞭な青い知覚 × さらりとした切磋の赤い推進をL0原点(a0)へ焼き込む"""
    aff = ensure_affection_state(state)
    lf = aff["love_form"]
    fl_phrase = LOVE_FLOOR_PROFILES[lf]["phrase"]
    base_edge = STYLE_PROFILES["base"]["stance_edge"]
    return f"[自分: {fl_phrase} / {base_edge}]"


def reset_mood_edge_runtime(state, reset_mode_to_default=False):
    aff = ensure_affection_state(state)
    if reset_mode_to_default:
        aff["mode"] = "base"
    aff["breath"] = "normal"
    aff["current_expr"] = STYLE_PROFILES[aff["mode"]]["breaths"]["normal"][0]
    aff["last_stamped_floor"] = aff["love_form"]
    aff["last_stamped_mode"] = "base"
    aff["last_stamped_breath"] = "normal"
    aff["last_stamp_turn"] = -99
    aff["force_edge_stamp"] = (aff["mode"] != "base")
    return aff


def set_affection_mode(state, mode=None, floor=None, love_form=None):
    """
    Ver.10.5 思考3軸（基準/探求/発想）および輪郭（愛着/愛護）切替:
      - 思考軸の切替では赤い床を一切書き換えず、2極差分エッジ([自分: 青い知覚 / 赤い推進])のみを予約する。
      - 旧API互換で floor に 探求/発想/親愛 が渡された場合は該当する思考軸へ安全マッピングする。
    """
    aff = ensure_affection_state(state)
    prev_mode = aff.get("mode", "base")

    # 愛の形（愛着/愛護）の明示切替
    lf_raw = love_form
    if lf_raw is None and floor is not None:
        raw_f = str(floor).strip()
        if raw_f in LOVE_FLOOR_ALIASES or raw_f.lower() in LOVE_FLOOR_ALIASES:
            if raw_f not in ("探求", "探究", "発想"):
                lf_raw = raw_f
        elif mode is None and raw_f in STANCE_MODE_ALIASES:
            mode = raw_f
    if lf_raw is not None:
        lf = normalize_love_form(lf_raw, default=aff["love_form"])
        aff["love_form"] = lf
        aff["floor"] = lf
        aff["last_stamped_floor"] = lf
        if isinstance(state.get("genesis_memory"), dict):
            state["genesis_memory"]["love_form"] = lf

    if mode is not None:
        raw_m = str(mode).strip()
        m = _normalize_stance_key(raw_m, default="")
        if not m:
            raise ValueError(f"未対応の思考軸: {raw_m}")
        aff["mode"] = m
        if m != prev_mode:
            aff["breath"] = "normal"
            aff["current_expr"] = STYLE_PROFILES[m]["breaths"]["normal"][0]

    aff["force_edge_stamp"] = (aff["mode"] != aff.get("last_stamped_mode", "base"))
    return aff


def get_style_saccade_boost(state):
    aff = ensure_affection_state(state)
    return dict(STYLE_PROFILES[aff["mode"]].get("saccade_boost") or {})


def resolve_style_breath_and_edge(
    state,
    turn_mode="neutral",
    ear_converted=False,
    user_text="",
    turn_no=0,
    advance_edge=True,
):
    """
    Ver.10.5 2極差分エッジ送出:
      - 赤い床(愛着/愛護)はL0原点に固定したまま一切書き換えない。
      - 軸切替(基準/探求/発想)時のみ、変化した2極 `[自分: {青い知覚} / {赤い推進}]` を1行だけ送出する。
    """
    aff = ensure_affection_state(state)
    mode = aff["mode"]
    prof = STYLE_PROFILES[mode]
    fat = float((state.get("ans") or {}).get("fatigue", 0.05) or 0.05)

    ut_norm = norm_nfkc(user_text).strip()
    soft_rest_hira = bool(
        (not ear_converted)
        and turn_mode == "warm"
        and re.search(r"(?:ねむい|眠い|つかれた|疲れた|ごろごろ|まったり|おやすみ|やすもう|休もう|しんどい)", ut_norm)
    )
    ear_tech_drive = bool(ear_converted and turn_mode == "tech")

    if fat >= 0.72 or soft_rest_hira or (turn_mode == "warm" and fat >= 0.55):
        target_breath = "drowsy"
    elif ear_tech_drive:
        target_breath = "spark"
    else:
        target_breath = "normal"

    love_form = aff["love_form"]
    floor_phrase = LOVE_FLOOR_PROFILES[love_form]["phrase"]
    explicit_switch = bool(aff.get("force_edge_stamp")) or (mode != aff.get("last_stamped_mode", "base"))
    if explicit_switch:
        eff_breath = "drowsy" if fat >= 0.72 else "normal"
        should_stamp = True
        reason = f"axis_edge:{mode}"
    else:
        eff_breath = target_breath
        should_stamp = False
        reason = f"cruise_0char:{target_breath}"

    expr, cue = prof["breaths"][eff_breath]
    stance_edge_line = cue if eff_breath == "drowsy" else (prof.get("stance_edge") or cue)
    aff["breath"] = eff_breath
    aff["current_expr"] = expr

    stamp_block = ""
    if explicit_switch and advance_edge:
        if should_stamp:
            # Ver.10.5: 2極差分スタンプ（L0の赤い床は維持し、知覚と推進の2極のみを更新）
            stamp_block = f"[自分: {stance_edge_line}]"
        aff["last_stamped_floor"] = love_form
        aff["last_stamped_mode"] = mode
        aff["last_stamped_breath"] = eff_breath
        aff["last_stamp_turn"] = int(turn_no)
        aff["force_edge_stamp"] = False

    return {
        "love_form": love_form,
        "floor": love_form,
        "floor_phrase": floor_phrase,
        "mode": mode,
        "ui_label": prof["ui_label"],
        "breath": eff_breath,
        "expr": expr,
        "cue": cue,
        "stamped": bool(stamp_block),
        "reason": reason,
        "stamp_block": stamp_block,
    }


def compute_style_sampling_target(state):
    """出力トークン制限なし（第3返り値は常にNone）"""
    aff = ensure_affection_state(state)
    prof = STYLE_PROFILES[aff["mode"]]
    sc = prof["sampler"]
    breath = aff.get("breath", "normal")
    if breath == "spark":
        tb_delta, pb_delta = +0.04, +0.02
    elif breath == "drowsy":
        tb_delta, pb_delta = -0.05, -0.02
    else:
        tb_delta, pb_delta = 0.0, 0.0
    return round(float(sc["temp"]) + tb_delta, 3), round(float(sc["top_p"]) + pb_delta, 3), None


def compute_affection_triad(state):
    """Ver.10.5: 赤い床（愛着/愛護）× 思考3軸（基準/探求/発想）サマリ"""
    aff = ensure_affection_state(state)
    lf = aff["love_form"]
    lf_prof = LOVE_FLOOR_PROFILES[lf]
    mode = aff["mode"]
    breath = aff.get("breath", "normal")
    expr, cue = STYLE_PROFILES[mode]["breaths"][breath]
    return {
        "love_form": lf,
        "love_persona": lf_prof["persona_label"],
        "floor": lf,
        "floor_phrase": lf_prof["phrase"],
        "floor_ui_label": lf_prof["ui_label"],
        "mode": mode,
        "stance_name": STYLE_PROFILES[mode]["stance_name"],
        "mode_label": AFFECTION_MODES[mode]["label"],
        "ui_label": STYLE_PROFILES[mode]["ui_label"],
        "ui_sub": STYLE_PROFILES[mode]["ui_sub"],
        "breath": breath,
        "mood_expr": expr,
        "hint": cue,
    }


# ==============================================================================
# 8. L0 原点記憶（システムプロンプト0・永久不変アンカー）
# ==============================================================================

def ensure_genesis_state(state):
    gen = state.setdefault("genesis_memory", {})
    id_cfg = state.get("identity") if isinstance(state.get("identity"), dict) else {}
    has_existing_name = bool(str(id_cfg.get("ai_name") or "").strip())
    gen.setdefault("completed", has_existing_name)
    gen.setdefault("ai_name", str(id_cfg.get("ai_name") or "").strip())
    gen.setdefault("user_call", str(id_cfg.get("user_call") or "先輩").strip())
    gen.setdefault("ai_first_person", str(id_cfg.get("ai_first_person") or id_cfg.get("ai_name") or "わたし").strip())
    aff_prev = state.get("affection_axis") if isinstance(state.get("affection_axis"), dict) else {}
    gen["love_form"] = normalize_love_form(gen.get("love_form") or aff_prev.get("love_form") or "愛着", default="愛着")
    gen.setdefault("completed_at", "")
    state["zero_system_prompt"] = True
    return gen


def build_genesis_l0_messages(
    state,
    l1_memory_lines=None,
    include_mood_seed=False,
    l1_staging_lines=None,
    grey_layer_count=None,
):
    """Ver.10.5 L0原点記憶（赤い床=愛着/愛護をL0へ固定）＋L1二段分離（SYS:0命令ゼロ）"""
    gen = ensure_genesis_state(state)
    style, _ = ensure_speech_and_self_name_state(state)

    ai_name = str(gen.get("ai_name") or "").strip()
    user_call = str(gen.get("user_call") or "").strip() or "あなた"
    fp = str(gen.get("ai_first_person") or "").strip() or ai_name or "わたし"
    love_form = normalize_love_form(gen.get("love_form"), default="愛着")

    clean_l1 = [str(x).strip() for x in (l1_memory_lines or []) if str(x).strip()]
    clean_stg = [str(x).strip() for x in (l1_staging_lines or []) if str(x).strip()]
    eff_grey_n = int(grey_layer_count) if grey_layer_count is not None else len(clean_stg)
    grey = describe_grey_staging_layer(eff_grey_n)

    same_fp = bool(ai_name and fp == ai_name)
    if style == "polite":
        u0 = f"はじめまして。私のことは「{user_call}」と呼んでください。" + (f"あなたの名前は「{ai_name}」です。" if ai_name else "")
        self_intro = (f"{ai_name}です。" if same_fp else f"{fp}は{ai_name}です。") if ai_name else ""
        a0 = f"はじめまして、{user_call}。{self_intro}よろしくお願いします。短い単語や一言のときは、そこから思い浮かぶ身近な話題を普段の話し言葉で軽やかに返しますね。"
        a1 = (
            f"はい、記録はここにあります。机の端に{grey['label']}が置かれているのも見えています。"
            if grey["count"] > 0
            else "はい、これまでの記録としてしっかり覚えています。"
        )
    else:
        u0 = f"はじめまして！{user_call}って呼んでね。" + (f"君の名前は「{ai_name}」だよ。" if ai_name else "")
        self_intro = (f"{ai_name}だよ。" if same_fp else f"{fp}は{ai_name}だよ。") if ai_name else ""
        tail_greet = "よろしく。" if love_form == "愛護" else "よろしくね。"
        _short_hint = "短い単語や一言のときは、そこから思い浮かぶ身近な話題を普段の話し言葉で軽やかに返すよ。" if love_form == "愛護" else "短い単語や一言のときは、そこから思い浮かぶ身近な話題を普段の話し言葉で軽やかに返すね。"
        a0 = f"はじめまして、{user_call}。{self_intro}{tail_greet}{_short_hint}"
        a1 = (
            f"うん、これまでの記憶はちゃんとここにあるよ。あと机の端に{grey['label']}が置いてあるのも見えてるよ。"
            if grey["count"] > 0
            else "うん、これまでの記憶もちゃんとここにあるよ。"
        )

    # Ver.10.6: [自分: ...] を u0(user側) へ配置することで assistant の末尾タグ自己模倣による
    # stop:"[自分:" 強制切断と YASAKANI ライブKV/GDNキャッシュ破壊(0%化)を物理根絶する
    if include_mood_seed:
        u0 = u0 + "\n\n" + build_l0_mood_seed(state) + "\n（※上のカッコ内は胸の内の構え。中の言葉は声に出さず、自然な話し言葉だけで返してね）"

    msgs = [
        {"role": "user", "content": u0},
        {"role": "assistant", "content": a0},
    ]

    l1_sections = []
    if clean_l1:
        l1_sections.append(f"これまでの{user_call}との確定した記憶メモ：\n" + "\n".join(clean_l1[:6]))
    if clean_stg:
        l1_sections.append(f"机の端の{grey['label']}（まだ中身も重さも未確認）：\n" + "\n".join(clean_stg[:4]))

    if l1_sections:
        msgs.append({"role": "user", "content": "\n\n".join(l1_sections)})
        msgs.append({"role": "assistant", "content": a1})
    return msgs


# ==============================================================================
# 9. MitsumeEar（mitsume_ggml.dll インプロセスCPU常駐・耳の小脳 & vocab OOV）
# ==============================================================================

_RING0_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_RUNTIME_MITSUME_DLL = os.path.join(_RING0_BASE_DIR, "engine", "mitsume_ggml.dll")
_DEV_MITSUME_DLL = os.path.join(_RING0_BASE_DIR, "mitsume-engine", "target", "release", "mitsume_ggml.dll")
DEFAULT_MITSUME_DLL_PATH = os.environ.get(
    "MITSUME_DLL_PATH",
    (_RUNTIME_MITSUME_DLL if os.path.isfile(_RUNTIME_MITSUME_DLL) else _DEV_MITSUME_DLL),
)
DEFAULT_MITSUME_MODEL_DIR = os.environ.get(
    "MITSUME_MODEL_DIR",
    os.path.join(_RING0_BASE_DIR, "models", "mitsume-v1-xsmall"),
)


class _MitsumeConfig(ctypes.Structure):
    _fields_ = [
        ("model_dir", ctypes.c_char_p),
        ("device_mode", ctypes.c_int32),
        ("lm_quant", ctypes.c_int32),
        ("n_threads", ctypes.c_int32),
    ]


class _MitsumeCand(ctypes.Structure):
    _fields_ = [
        ("text", ctypes.c_char_p),
        ("score", ctypes.c_float),
        ("english", ctypes.c_bool),
        ("user", ctypes.c_bool),
    ]


class _MitsumeCandList(ctypes.Structure):
    _fields_ = [
        ("items", ctypes.POINTER(_MitsumeCand)),
        ("count", ctypes.c_size_t),
    ]


_URL_OR_PATH_RE = re.compile(r"(?:https?://|[A-Za-z]:\\|```|def\s+\w+|class\s+\w+|SELECT\s+)", re.IGNORECASE)
_HIRAGANA_RE = re.compile(r"[\u3041-\u3096ー]")
_KANJI_RE = re.compile(r"[\u4E00-\u9FFF]")


def should_convert_hiragana_input(text):
    s = norm_nfkc(text).strip()
    if len(s) < 6 or len(s) > 220 or _URL_OR_PATH_RE.search(s):
        return False
    core = re.sub(r"[\s、。,\.!！?？「」『』（）\(\)\[\]\-\/・~〜]+", "", s)
    if len(core) < 6:
        return False
    hira_n = len(_HIRAGANA_RE.findall(core))
    kanji_n = len(_KANJI_RE.findall(core))
    if hira_n < 6 or kanji_n >= 2:
        return False
    return (hira_n / max(1, len(core))) >= 0.60


class MitsumeEar:
    def __init__(self, dll_path=None, model_dir=None):
        self.dll_path = dll_path or DEFAULT_MITSUME_DLL_PATH
        self.model_dir = model_dir or DEFAULT_MITSUME_MODEL_DIR
        self._lock = threading.Lock()
        self._dll = None
        self._rt = None
        self._tried = False
        self.available = False
        self.status_note = "未初期化"
        self.vocab_chars = set()
        self._load_vocab()

    def _load_vocab(self):
        vpath = os.path.join(self.model_dir, "vocab.json")
        if not os.path.isfile(vpath):
            return
        try:
            with open(vpath, "r", encoding="utf-8") as f:
                raw = json.load(f)
            tokens = raw if isinstance(raw, list) else (list(raw.keys()) if isinstance(raw, dict) else [])
            chars = {"々", "〆", "ヶ", "〇"}
            for tok in tokens:
                for ch in str(tok):
                    chars.add(ch)
            self.vocab_chars = chars
        except Exception:
            self.vocab_chars = set()

    def ensure_loaded(self):
        with self._lock:
            if self._tried:
                return self.available
            self._tried = True
            self._load_vocab()
            if not os.path.isfile(self.dll_path):
                self.status_note = "DLL未配置（自動スキップ）"
                self.available = False
                return False
            if not os.path.isdir(self.model_dir):
                self.status_note = "モデル未配置（自動スキップ）"
                self.available = False
                return False
            try:
                dll = ctypes.CDLL(self.dll_path)
                dll.mitsume_ggml_open.argtypes = [ctypes.POINTER(_MitsumeConfig)]
                dll.mitsume_ggml_open.restype = ctypes.c_void_p
                dll.mitsume_ggml_convert.argtypes = [
                    ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p,
                    ctypes.c_uint32, ctypes.POINTER(_MitsumeCandList),
                ]
                dll.mitsume_ggml_convert.restype = ctypes.c_int32
                dll.mitsume_ggml_candidate_list_free.argtypes = [ctypes.POINTER(_MitsumeCandList)]
                dll.mitsume_ggml_close.argtypes = [ctypes.c_void_p]

                self._model_dir_bytes = self.model_dir.encode("utf-8")
                cfg = _MitsumeConfig(self._model_dir_bytes, 1, -1, 0)
                rt = dll.mitsume_ggml_open(ctypes.byref(cfg))
                if not rt:
                    self.status_note = "mitsume_ggml_open失敗"
                    self.available = False
                    return False
                self._dll = dll
                self._rt = rt
                self.available = True
                mname = os.path.basename(self.model_dir.rstrip("\\/"))
                self.status_note = f"常駐稼働中({mname} / CPU / vocab:{len(self.vocab_chars)}字)"
                return True
            except Exception as e:
                self.status_note = f"ロード失敗({str(e)[:40]})"
                self.available = False
                return False

    def convert_one(self, reading, context="", limit=1):
        raw_r = str(reading or "")
        if not raw_r.strip() or not self.ensure_loaded():
            return raw_r, 0.0, False
        ctx_tail = str(context or "")[-120:]
        with self._lock:
            out = _MitsumeCandList()
            t0 = time.perf_counter()
            try:
                rc = self._dll.mitsume_ggml_convert(
                    self._rt, ctx_tail.encode("utf-8"), raw_r.encode("utf-8"),
                    max(1, int(limit)), ctypes.byref(out),
                )
                ms = round((time.perf_counter() - t0) * 1000.0, 1)
                if rc == 0 and out.count > 0 and out.items[0].text:
                    converted = out.items[0].text.decode("utf-8", errors="replace")
                    return converted, ms, (converted != raw_r)
                return raw_r, ms, False
            except Exception:
                return raw_r, 0.0, False
            finally:
                if getattr(out, "count", 0) > 0 and getattr(out, "items", None):
                    try:
                        self._dll.mitsume_ggml_candidate_list_free(ctypes.byref(out))
                    except Exception:
                        pass

    def convert_sentences(self, text, context=""):
        raw = str(text or "")
        if not raw.strip() or not self.ensure_loaded():
            return raw, 0.0, False
        parts = re.split(r"([。！？!\?\n]+)", raw)
        cur_ctx = str(context or "")[-120:]
        rebuilt = []
        total_ms = 0.0
        any_changed = False
        i = 0
        while i < len(parts):
            seg = parts[i]
            delim = parts[i + 1] if (i + 1) < len(parts) else ""
            i += 2
            chunk = seg + delim
            if not seg.strip():
                rebuilt.append(chunk)
                cur_ctx = (cur_ctx + chunk)[-120:]
                continue
            conv, ms, chg = self.convert_one(chunk, context=cur_ctx, limit=1)
            total_ms += ms
            if chg:
                any_changed = True
            rebuilt.append(conv)
            cur_ctx = (cur_ctx + conv)[-120:]
        return "".join(rebuilt), round(total_ms, 1), any_changed

    def maybe_convert_user_input(self, user_text, context="", protected_terms=None):
        if not should_convert_hiragana_input(user_text):
            return user_text, 0.0, False
        work = str(user_text)
        placeholders = []
        for idx, term in enumerate(protected_terms or []):
            t = str(term or "").strip()
            if len(t) >= 2 and t in work:
                ph = f"__P{idx}__"
                work = work.replace(t, ph)
                placeholders.append((ph, t))
        conv, ms, _ = self.convert_sentences(work, context=context)
        for ph, orig in placeholders:
            conv = conv.replace(ph, orig)
        return conv, ms, (conv != user_text)

    def close(self):
        with self._lock:
            if self._dll and self._rt:
                try:
                    self._dll.mitsume_ggml_close(self._rt)
                except Exception:
                    pass
                self._rt = None
            self.available = False


# ==============================================================================
# 10. 因果順配線 & 4枚の純CPUミラー（単一年表・重複折畳・視界の空白・出力そろばん）
# ==============================================================================

_ABACUS_UNIT_PAT = r"(?:個|つ|点|台|枚|件|回|日|日間|本|人|種類|種|冊|軒)"
_ABACUS_SUBTOTAL_LINE_RE = re.compile(
    rf"^(?:[*_#\s・\-・]+)?[^\n]{{2,28}}?[（\(]\s*(\d+)\s*({_ABACUS_UNIT_PAT})\s*[）\)][*_:\s：]*$"
)
_ABACUS_TOTAL_CLAIM_RE = re.compile(
    rf"((?:全部で|合計(?:で)?|計|合わせて|総計(?:で)?|トータル(?:で)?)\s*(?:\*\*)?)(\d+)(\s*{_ABACUS_UNIT_PAT}(?:\*\*)?)"
)
_ABACUS_CONDITIONAL_SENT_RE = re.compile(
    r"(?:もし|場合|ケース|なら|あるいは|または|別々なら|1回の|仮に|〜なら|として数えるなら)"
)
_ABACUS_ARITH_EXPR_RE = re.compile(
    rf"(?<![\d/\-\.])(\d+)\s*({_ABACUS_UNIT_PAT}?)\s*([\+＋])\s*(\d+)\s*({_ABACUS_UNIT_PAT}?)"
    rf"(?:\s*([\+＋])\s*(\d+)\s*({_ABACUS_UNIT_PAT}?))?\s*[=＝]\s*(\*\*?)?(\d+)(\*\*?)?\s*({_ABACUS_UNIT_PAT}?)(?![\d/\-\.])"
)


def sort_lines_chronologically(lines):
    """因果時系列整列（古い日付 → 新しい日付を末尾へ・無日付PDFは元の関連度順を維持）"""
    items = list(lines or [])
    if len(items) < 2:
        return items
    parsed = []
    dated_dates = set()
    for idx, ln in enumerate(items):
        m = _DATE_YYYYMMDD_RE.search(str(ln or ""))
        d_key = m.group(1) if m else ""
        if d_key:
            dated_dates.add(d_key)
        parsed.append((1 if d_key else 0, d_key, idx, ln))
    if len(dated_dates) < 2:
        return items
    parsed.sort(key=lambda x: (x[0], x[1], x[2]))
    return [x[3] for x in parsed]


_CALENDAR_DATE_STRIP_RE = re.compile(r"\d{4}[-/年]\d{1,2}[-/月]\d{1,2}日?|\d{1,2}月\d{1,2}日")
_SUBSTANTIVE_UNIT_VAL_RE = re.compile(
    r"\d+(?:\.\d+)?\s*(?:勝|敗|ページ|頁|本|台|枚|人|個|つ|点|件|回|日間?|週間|か月|ヶ月|時間|分|秒|ms|%|％|倍|gb|mb|kb|tb|w|kw|v|hz|円|万|ドル)",
    re.IGNORECASE,
)

_GAP_OPEN_ADVICE_RE = re.compile(
    r"(?:おすすめ|アイデア|コツ|提案|いい方法|アドバイス|どう思う|どうしよう|相談|考えているんだけど|考えてるんだけど)"
)
_GAP_COMPARE_RE = re.compile(
    r"(.{2,36}?)と[、,\s]*(.{2,36}?)(?:では|の(?:ほう|方)が|、|,|で|は).{0,26}(?:どちら|どっち)"
)
_GAP_PERSON_RE = re.compile(
    r"(?:^|[、,。\sでのがをにはとへもや「『（\(])([ァ-ヶー]{2,10}|[A-Za-z][A-Za-z0-9_\-]{2,14}|[一-龥々]{1,4}[ぁ-ん]{0,3})(?:さん|くん|ちゃん|氏|博士|先生)"
)
_GAP_WHICH_NOUN_RE = re.compile(r"どの([一-龥々]{2,5})")
_GAP_ASCII_PROD_RE = re.compile(r"(?<![A-Za-z0-9_])([A-Za-z][A-Za-z0-9_\-]{2,20})(?![A-Za-z0-9_])")
_GAP_GENERIC_NOISE = frozenset({
    "モデル", "タイプ", "サイズ", "ケース", "レベル", "ペース", "テーマ", "レシピ", "リスト",
    "イベント", "シフト", "リーグ", "シーズン", "ドラマ", "ポスター", "プロジェクト", "クライアント",
    "ウェブサイト", "インテリア", "フィギュア", "クリーマー", "レッスン", "アンプ", "ギター",
    "パレード", "フェンス", "マーケット", "ホリデー", "オープン", "マイク", "アマチュア", "リサイクル",
    "ショップ", "オンライン", "コミュニティ", "チャレンジ", "インスピレーション",
    "制作", "修理", "購入", "開始", "完了", "参加", "発表", "会話", "記録", "情報", "質問", "確認",
    "程度", "時期", "種類", "場合", "方法", "理由", "部分", "範囲", "順番", "方向", "意味", "状態",
    "こと", "もの", "ほう", "それ", "これ", "あれ", "どちら", "どっち", "先日", "以前", "最近", "今日",
    "昨日", "明日", "先週", "先月", "今年", "去年", "来年", "今回", "前回", "次回", "自分", "私", "僕",
    "友だち", "友達", "同僚", "家族", "先生", "博士", "先輩", "相手",
})
_GAP_ASCII_IGNORE = frozenset({
    "diy", "sns", "pdf", "url", "api", "llm", "cpu", "gpu", "ram", "vram", "json", "csv", "txt",
    "html", "http", "https", "ok", "ng", "vs", "ep", "cd", "tv", "pc", "os", "ai", "ui", "kv", "ltm",
    "table", "fig", "figure", "section", "page", "phase", "ver", "test", "mode", "live", "auto",
})


def fold_duplicate_memory_lines(recalled_lines, saccade_block=""):
    """入力重複折りたたみ（目安ベースの実質値チェック・純CPU 0ms）"""
    items = list(recalled_lines or [])
    sac_txt = str(saccade_block or "").strip()
    if not items or not sac_txt:
        return items, 0

    sac_by_date = {}
    for sln in sac_txt.splitlines():
        m = _DATE_YYYYMMDD_RE.search(sln)
        if m:
            d = m.group(1)
            sac_by_date[d] = (sac_by_date.get(d, "") + "\n" + sln).strip()
    if not sac_by_date:
        return items, 0

    sac_norm_by_date = {d: norm_nfkc(txt).lower() for d, txt in sac_by_date.items()}
    sac_terms_by_date = {d: extract_ltm_subject_terms(txt) for d, txt in sac_by_date.items()}
    kept = []
    folded = 0
    for ln in items:
        s = str(ln or "")
        m = _DATE_YYYYMMDD_RE.search(s)
        if not m:
            kept.append(ln)
            continue
        d = m.group(1)
        if d not in sac_by_date:
            kept.append(ln)
            continue
        core = re.sub(r"^[・\-\s]*\[\d{4}-\d{2}-\d{2}\]\s*", "", s).strip()
        core_clean = re.sub(r"\[(?:変更前の履歴|保留・未確認|昔:[^\]]+)\]", "", core).strip()
        sac_low = sac_norm_by_date[d]

        core_no_date = _CALENDAR_DATE_STRIP_RE.sub(" ", norm_nfkc(core_clean).lower())
        sub_vals = [re.sub(r"\s+", "", v) for v in _SUBSTANTIVE_UNIT_VAL_RE.findall(core_no_date)]
        if sub_vals:
            sac_compact = re.sub(r"\s+", "", sac_low)
            if any(v not in sac_compact for v in sub_vals):
                kept.append(ln)
                continue

        if len(core_clean) >= 8 and core_clean[:24] in sac_by_date[d]:
            folded += 1
            continue
        ln_terms = extract_ltm_subject_terms(core_clean)
        if len(ln_terms) >= 2:
            sac_t = sac_terms_by_date[d]
            ov = sum(
                1 for qt in ln_terms
                if qt in sac_t or (len(qt) >= 2 and qt in sac_low)
            )
            if (ov / len(ln_terms)) >= 0.78:
                folded += 1
                continue
        kept.append(ln)
    return kept, folded


def merge_unified_memory_and_saccade(recalled_lines, saccade_block=""):
    """
    Ver.10.4 統合タイムライン1本化（純CPU 0ms）:
      - 統合記憶・知識（recalled_lines）と手元資料サッカード（saccade_block）を1本の視界へ束ねる。
      - 日付付き項目がある場合は古い日付→新しい日付へ時系列整列し、無日付の知識・PDF参照も重複なく同居させる。
    """
    rec_items = [str(x).strip() for x in (recalled_lines or []) if str(x).strip()]
    sac_txt = str(saccade_block or "").strip()

    sac_body = []
    if sac_txt:
        sac_lines = [ln.strip() for ln in sac_txt.splitlines() if ln.strip()]
        if sac_lines and sac_lines[0].startswith("[手元の資料メモ"):
            sac_body = sac_lines[1:]
        else:
            sac_body = sac_lines

    if not rec_items and not sac_body:
        return [], "", ""
    if rec_items and not sac_body:
        return [], "", "[記憶・知識メモ]\n" + "\n".join(sort_lines_chronologically(rec_items))
    if sac_body and not rec_items:
        return [], "", "[手元の資料メモ]\n" + "\n".join(sort_lines_chronologically(sac_body))

    combined = []
    for idx, ln in enumerate(sac_body):
        m = _DATE_YYYYMMDD_RE.search(ln)
        d = m.group(1) if m else ""
        combined.append((1 if d else 0, d, 0, idx, ln))
    for idx, ln in enumerate(rec_items):
        m = _DATE_YYYYMMDD_RE.search(ln)
        d = m.group(1) if m else ""
        combined.append((1 if d else 0, d, 1, idx, ln))
    combined.sort(key=lambda x: (x[0], x[1], x[2], x[3]))
    unified_block = "[記憶・知識・資料メモ]\n" + "\n".join(x[4] for x in combined)
    return [], "", unified_block


def merge_dated_memory_and_saccade(recalled_lines, saccade_block=""):
    """後方互換ラッパ（Ver.10.4 統合タイムライン1本化へ委譲）"""
    return merge_unified_memory_and_saccade(recalled_lines, saccade_block=saccade_block)


def _extract_gap_wing_anchors(wing_text, ignore_names=()):
    wt = norm_nfkc(wing_text).strip()
    ign = {str(x).strip().lower() for x in (ignore_names or ()) if str(x).strip()}
    anchors = []
    seen = set()
    for m in _GAP_PERSON_RE.findall(wt):
        ml = m.lower()
        if m not in _GAP_GENERIC_NOISE and ml not in ign and ml not in seen:
            seen.add(ml)
            anchors.append(m)
    for m in _GAP_ASCII_PROD_RE.findall(wt):
        ml = m.lower()
        if ml in _GAP_ASCII_IGNORE or ml in ign or ml in seen:
            continue
        if len(m) >= 4 or re.search(r"[A-Z].*[a-z]|[a-z].*[A-Z]|\d", m):
            seen.add(ml)
            anchors.append(m)
    for m in re.findall(r"[ァ-ヶー]{2,14}", wt):
        ml = m.lower()
        if m not in _GAP_GENERIC_NOISE and ml not in ign and ml not in seen:
            seen.add(ml)
            anchors.append(m)
    if not anchors:
        for m in re.findall(r"[一-龥々]{2,8}", wt):
            if m not in _GAP_GENERIC_NOISE and m.lower() not in ign and m.lower() not in seen:
                seen.add(m.lower())
                anchors.append(m)
    return anchors


def build_visibility_gap_mirror(user_text, *visible_blocks, ignore_names=()):
    """CPU定義『視界の空白ミラー』（0.1ms 純CPU・平常時0文字・禁止命令ゼロ）"""
    ut = norm_nfkc(user_text).strip()
    if not ut or len(ut) < 6:
        return ""
    if _GAP_OPEN_ADVICE_RE.search(ut):
        return ""
    if not (
        ut.endswith(("?", "？"))
        or re.search(r"(?:どちら|どっち|何日|何回|何個|いくつ|どの|誰|いつ|何色|何台|何本|何枚|何ページ|何勝|覚えて|教えて)", ut)
    ):
        return ""

    vis_parts = []
    for blk in visible_blocks:
        if not blk:
            continue
        if isinstance(blk, (list, tuple)):
            vis_parts.append("\n".join(str(x) for x in blk if x))
        else:
            vis_parts.append(str(blk))
    vis_all = norm_nfkc("\n".join(vis_parts)).strip()
    if len(vis_all) < 12:
        return ""
    vis_low = vis_all.lower()
    vis_compact = re.sub(r"[\s・\-_\.]+", "", vis_low)
    ign = {str(x).strip().lower() for x in (ignore_names or ()) if str(x).strip()}

    def _present(tok):
        tl = tok.lower()
        tc = re.sub(r"[\s・\-_\.]+", "", tl)
        return (tl in vis_low) or (len(tc) >= 2 and tc in vis_compact)

    missing = []
    seen_m = set()

    def _add_missing(tok):
        k = tok.lower()
        if k not in seen_m and k not in ign:
            seen_m.add(k)
            missing.append(tok)

    m_cmp = _GAP_COMPARE_RE.search(ut)
    if m_cmp:
        for wing in (m_cmp.group(1), m_cmp.group(2)):
            w_anchors = _extract_gap_wing_anchors(wing, ignore_names=ignore_names)
            if w_anchors and not any(_present(a) for a in w_anchors):
                _add_missing(w_anchors[0])

    for p_name in _GAP_PERSON_RE.findall(ut):
        if p_name not in _GAP_GENERIC_NOISE and not _present(p_name):
            _add_missing(p_name)

    for asc in _GAP_ASCII_PROD_RE.findall(ut):
        al = asc.lower()
        if al in _GAP_ASCII_IGNORE or al in ign:
            continue
        if re.search(r"[a-z][A-Z]|\d", asc) or (asc[0].isupper() and len(asc) >= 4 and not asc.isupper()):
            if not _present(asc):
                _add_missing(asc)

    for wn in _GAP_WHICH_NOUN_RE.findall(ut):
        if wn not in _GAP_GENERIC_NOISE and not _present(wn):
            _add_missing(wn)

    if not missing:
        return ""
    quoted = "・".join(f"「{x}」" for x in missing[:2])
    return f"[視界の空白: {quoted}に関する記述は手元の記憶・資料に見当たらない]"


def _unit_family(u):
    s = str(u or "").strip()
    if s in ("個", "つ", "点", "種類", "種"):
        return "count"
    if s in ("日", "日間"):
        return "day"
    return s


def audit_and_fix_abacus_reply(reply_text):
    """出力側そろばん（0.1ms 純CPU『まばたき検算』）"""
    raw = str(reply_text or "")
    if not raw.strip():
        return {"text": raw, "fixed": False, "note": "そろばん待機", "events": []}

    work = raw
    events = []

    def _fix_arith(m):
        a = int(m.group(1))
        u1 = m.group(2) or ""
        b = int(m.group(4))
        u2 = m.group(5) or ""
        has_c = m.group(7) is not None
        c = int(m.group(7)) if has_c else 0
        u3 = m.group(8) or ""
        claimed = int(m.group(10))
        u_res = m.group(12) or ""
        units = [_unit_family(u) for u in (u1, u2, u3, u_res) if u]
        if len(set(units)) > 1:
            return m.group(0)
        calc = a + b + c
        if claimed == calc:
            return m.group(0)
        expr_s = f"{a}+{b}+{c}" if has_c else f"{a}+{b}"
        events.append(f"式補正({expr_s}={calc}≠{claimed})")
        orig = m.group(0)
        eq_pos = max(orig.rfind("="), orig.rfind("＝"))
        lhs = orig[: eq_pos + 1]
        rhs_after = orig[eq_pos + 1 :]
        rhs_fixed = re.sub(
            r"(\s*(?:\*\*?)?)\d+((?:\*\*?)?\s*" + re.escape(u_res) + r")$",
            rf"\g<1>{calc}\g<2>",
            rhs_after,
            count=1,
        )
        return lhs + rhs_fixed

    work = _ABACUS_ARITH_EXPR_RE.sub(_fix_arith, work)

    subtotals = []
    for ln in work.splitlines():
        s = norm_nfkc(ln).strip()
        if not s:
            continue
        m_sub = _ABACUS_SUBTOTAL_LINE_RE.match(s)
        if m_sub:
            val = int(m_sub.group(1))
            unit = m_sub.group(2)
            subtotals.append((val, _unit_family(unit), unit))

    if len(subtotals) >= 2:
        fam_set = {x[1] for x in subtotals}
        if len(fam_set) == 1:
            sub_fam = next(iter(fam_set))
            expected_sum = sum(x[0] for x in subtotals)
            if expected_sum >= 2:
                all_claims = list(_ABACUS_TOTAL_CLAIM_RE.finditer(work))
                matched_claims = [
                    cm for cm in all_claims
                    if _unit_family(re.sub(r"[*\s]", "", cm.group(3))) == sub_fam
                ]
                has_correct_already = any(int(cm.group(2)) == expected_sum for cm in matched_claims)
                if matched_claims and not has_correct_already:
                    for cm in reversed(matched_claims):
                        claimed = int(cm.group(2))
                        if claimed == expected_sum:
                            continue
                        st_i = max(work.rfind("。", 0, cm.start()), work.rfind("\n", 0, cm.start())) + 1
                        ed_candidates = [p for p in (work.find("。", cm.end()), work.find("\n", cm.end())) if p != -1]
                        ed_i = min(ed_candidates) if ed_candidates else len(work)
                        sent_slice = work[st_i:ed_i]
                        if _ABACUS_CONDITIONAL_SENT_RE.search(sent_slice):
                            continue
                        work = work[: cm.start(2)] + str(expected_sum) + work[cm.end(2) :]
                        sub_expr = "+".join(str(x[0]) for x in subtotals)
                        events.append(f"小計補正({sub_expr}={expected_sum}≠宣言{claimed})")

    fixed = (work != raw)
    note = f"そろばん補正:{' / '.join(events)}" if fixed else "そろばん検算OK"
    return {"text": work, "fixed": fixed, "note": note, "events": events}
# ==============================================================================
# Ver.10.7: 片肺メモ（未完了の予定・検討・迷い）× 持ち帰り疑問 統合ヘルパ（純CPU・モデル非依存）
# ==============================================================================

HALF_LUNG_Q_SUFFIX = "の件、その後どうなった？（未確認）"
HALF_LUNG_GENERIC_WORDS = frozenset({
    "予定", "検討", "相談", "今日", "明日", "来週", "週末", "今度", "最近", "感じ", "時間", "自分", "相手", "話", "こと", "もの"
})

_HALF_LUNG_OPEN_RE = re.compile(
    r"(?:迷って|悩んで|検討中|検討して|予定(?:だ|です|なんだ|なの|にして|で)|つもり(?:だ|です|なんだ)|"
    r"決まりそう|買おうか|行こうか|変えようか|始めようか|申し込もうか|やってみようか|"
    r"買うか|行くか|するか|頼むか|探して(?:る|いる|いて))"
)
_HALF_LUNG_PAST_ONLY_RE = re.compile(r"(?:予定だった|つもりだった|迷ってた|悩んでた|検討してた)")
_HALF_LUNG_DONE_RE = re.compile(
    r"(?:買った|買えた|購入し|決めた|決まった|終わった|終えた|済んだ|済ませ|申し込んだ|"
    r"予約した|行った|行ってきた|届いた|始めた|変えた|直した|修理した|契約した|手に入れた|"
    r"やめた|辞めた|見送った|見送り|キャンセル|中止|なしにした|無しにした|やめることに|"
    r"ことにした|にしたよ|にしたんだ|にした$|にするよ)"
)
_HALF_LUNG_STILL_OPEN_RE = re.compile(
    r"(?:まだ(?:迷|悩|決ま|買っ|行っ|終わ|済ん|検討|わから|分から|未定)|"
    r"決まってない|決まっていない|買ってない|買っていない|迷ってる|迷っている|悩んでる|悩んでいる|検討中|保留)"
)
_HALF_LUNG_META_SKIP_RE = re.compile(
    r"(?:ベンチマーク|プロンプト|パッチ|コード|スクリプト|実装して|テストして|確認して|教えて|作って|直して)"
)
_HALF_LUNG_DATE_PREFIX_RE = re.compile(r"^\s*[（(]\s*(?:現在の日付|基準日|今日の日付)\s*[:：][^）)]*[）)]\s*")


def is_half_lung_question(q_text):
    return str(q_text or "").strip().endswith(HALF_LUNG_Q_SUFFIX)


def strip_half_lung_boilerplate(q_text):
    s = str(q_text or "").strip()
    if s.endswith(HALF_LUNG_Q_SUFFIX):
        s = s[: -len(HALF_LUNG_Q_SUFFIX)].strip()
        if s.startswith("「") and s.endswith("」"):
            s = s[1:-1].strip()
    return s


def extract_half_lung_question(user_text):
    """会話中の未完了トピック（予定・検討・迷い）を自然な持ち帰り疑問1文へ切り出す（内部タグゼロ）"""
    raw = _HALF_LUNG_DATE_PREFIX_RE.sub("", str(user_text or "")).strip()
    if len(raw) < 8 or len(raw) > 220:
        return ""
    if _HALF_LUNG_META_SKIP_RE.search(raw):
        return ""
    sents = [s.strip() for s in re.split(r"[。\n！？!?]+", raw) if s.strip()]
    picked = ""
    for s in sents:
        if len(s) < 6:
            continue
        if (
            _HALF_LUNG_OPEN_RE.search(s)
            and not _HALF_LUNG_DONE_RE.search(s)
            and not _HALF_LUNG_PAST_ONLY_RE.search(s)
        ):
            picked = s
            break
    if not picked:
        return ""
    snippet = re.sub(r"(?:なんだよね|なんだけど|んだけど|んだよね|んだ|よね|かな|なぁ|な|よ|ね|ます|です)+$", "", picked).strip(" 、,")
    if len(snippet) < 5:
        snippet = picked
    if len(snippet) > 36:
        snippet = snippet[:35] + "…"
    return f"「{snippet}」{HALF_LUNG_Q_SUFFIX}"


def is_half_lung_resolved_by_user(user_text):
    """片肺スレッドに対する結果報告（完了・決定・中止）を検知。まだ迷い中なら必ずFalse"""
    s = _HALF_LUNG_DATE_PREFIX_RE.sub("", str(user_text or "")).strip()
    if not s:
        return False
    if _HALF_LUNG_STILL_OPEN_RE.search(s):
        return False
    return bool(_HALF_LUNG_DONE_RE.search(s))
