#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
bench_stage1_ltm.py — 減算認知OS Stage 1 長期記憶 5科目ベンチマークハーネス (Ver.9.6.1 保護記憶衝突確認・厳格採点対応)

使い方:
  1) 内在ベンチ（純CPU・LLM不要・1秒未満）:
     python bench_stage1_ltm.py --mode intrinsic

  2) 実機ベンチ（起動中の YASAKANI / llama.cpp へ接続・実メモリ完全隔離）:
     python bench_stage1_ltm.py --mode live --backend yasakani --engine-url http://127.0.0.1:8765

安全保証:
  - 本スクリプトは実行ごとに一時サンドボックスフォルダへ controller.py / kernel_ring0.py を複製して読み込むため、
    memory/ の実データ（state.json / long_term_memory.json / doc_chunks.json / gear_log.jsonl）は
    1バイトも読み書きしません。
  - 結果はカレントディレクトリに bench_stage1_report_<mode>_<timestamp>.json として保存されます。
"""

import argparse
import importlib.util
import json
import os
import re
import shutil
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timedelta


# ==============================================================================
# 0. サンドボックス読み込み（実メモリ完全隔離）
# ==============================================================================

def load_sandboxed_os(src_dir, backend, engine_url, model="default"):
    if not os.path.isfile(os.path.join(src_dir, 'kernel_ring0.py')) and os.path.isfile(os.path.join(os.path.dirname(src_dir), 'kernel_ring0.py')):
        src_dir = os.path.dirname(src_dir)
    sandbox_dir = tempfile.mkdtemp(prefix="subtractive_os_bench_s1_")
    for fname in ("kernel_ring0.py", "timeline_store.py", "ingest_gate.py", "controller.py"):
        src_path = os.path.join(src_dir, fname)
        if not os.path.isfile(src_path):
            raise FileNotFoundError(f"{src_path} が見つかりません。controller.py と同じフォルダで実行してください。")
        shutil.copy2(src_path, os.path.join(sandbox_dir, fname))

    # Mitsume DLL/モデルがあれば元の場所をそのまま参照（読み取り専用）
    for rel_dll in (os.path.join("engine", "mitsume_ggml.dll"), os.path.join("mitsume-engine", "target", "release", "mitsume_ggml.dll")):
        cand = os.path.join(src_dir, rel_dll)
        if os.path.isfile(cand):
            os.environ.setdefault("MITSUME_DLL_PATH", cand)
            break
    cand_model = os.path.join(src_dir, "models", "mitsume-v1-xsmall")
    if os.path.isdir(cand_model):
        os.environ.setdefault("MITSUME_MODEL_DIR", cand_model)

    os.environ["ENGINE_BACKEND"] = backend
    os.environ["ENGINE_URL"] = engine_url.rstrip("/")
    os.environ["ENGINE_MODEL"] = model
    os.environ.setdefault("YASAKANI_CAST_METER", "0")  # ベンチ中は/health余計な往復を止めて純粋速度を測る

    for mod_name in ("kernel_ring0", "timeline_store", "ingest_gate", "controller"):
        if mod_name in sys.modules:
            del sys.modules[mod_name]

    if sandbox_dir not in sys.path:
        sys.path.insert(0, sandbox_dir)

    import kernel_ring0 as ring0
    import controller as ctrl
    return sandbox_dir, ring0, ctrl


def reset_sandbox_state(ctrl, ring0, ai_name="つむぎ", user_call="先輩"):
    ctrl.save_long_term_memory([])
    ctrl.save_doc_store({"version": 1, "docs": [], "chunks": []})
    ctrl.save_temp_doc_store({"version": 1, "docs": [], "chunks": []})
    st = json.loads(json.dumps(ctrl.DEFAULT_STATE, ensure_ascii=False))
    st, _ = ctrl.ensure_state_schema(st)
    st["identity"] = {"preset": "partner", "ai_first_person": ai_name, "ai_name": ai_name, "user_call": user_call}
    st["genesis_memory"].update({
        "completed": True,
        "ai_name": ai_name,
        "user_call": user_call,
        "ai_first_person": ai_name,
        "completed_at": datetime.now().isoformat(timespec="seconds"),
    })
    st["session_prefix_l0_l1"] = []
    st["history"] = []
    st["pending_memories"] = []
    st["questions"] = []
    st["pinned_anchors"] = []
    st["ephemeral_sticky_notes"] = False
    ctrl.save_state(st)
    ctrl._restore_state_in_place(ctrl.STATE, st)
    return ctrl.STATE


def make_ltm_entry(ring0, item_id, text, domain, created_at, weight="mid", layers=0, source="対話"):
    rec = {
        "id": item_id,
        "text": text,
        "source_session": created_at[:10],
        "created_at": created_at,
        "recall_count": int(layers),
        "recall_hits": int(layers),
        "domain": domain,
        "source": source,
        "verified": "verified",
        "scope": "user" if domain == "memory" else "base",
        "status": "promoted",
        "posture": "seated",
        "weight": weight,
    }
    ring0.ensure_common_fields(rec, default_status="promoted", default_weight=weight, default_posture="seated")
    return rec


# ==============================================================================
# 1. ベンチマークデータセット定義（5科目）
# ==============================================================================

SUBJECT1_MEMORIES_OVERFLOW = [
    # 古い4件（L1の6枠から溢れる設計＝壁①の可視化ターゲット）
    ("m_old_1", "愛車の定期点検は毎年11月にディーラーで行う習慣がある。", "memory", "2026-10-02T10:00:00", "mid", 0, "愛車|定期点検|11月|ディーラー", "愛車の定期点検って毎年何月にどこでやってたっけ？", ["11月", "ディーラー"]),
    ("m_old_2", "一番好きな季節は空気が澄んだ秋の夕方である。", "memory", "2026-10-05T18:00:00", "mid", 0, "季節|秋|夕方", "僕が一番好きな季節と時間帯って覚えてる？", ["秋", "夕方"]),
    ("m_old_3", "ローカル制御APIのポート番号は8090番に固定してテストしている。", "knowledge", "2026-10-08T12:00:00", "mid", 0, "ポート|8090", "ローカル制御APIのテスト用ポート番号って何番に固定してたっけ？", ["8090"]),
    ("m_old_4", "論文PDFを取り込むときは最初に目次と参考文献を自動除外する方針。", "knowledge", "2026-10-10T15:00:00", "mid", 0, "PDF|目次|参考文献", "論文PDFを取り込むときの除外方針って何だったっけ？", ["目次", "参考文献"]),
]

SUBJECT1_MEMORIES_IN_L1 = [
    # 新しい・年輪あり6件（L1の6枠に収まる設計）
    ("m_top_1", "ローカル検証PCはVRAM 16GBのAMD GPUを搭載したWindows機である。", "memory", "2026-11-20T10:00:00", "heavy", 2, "VRAM|16GB|AMD", "僕のローカル検証PCのGPUとVRAM容量って覚えてる？", ["16GB", "AMD"]),
    ("m_top_2", "省電力検証では待機電力10%前提でアイドルと実行時の比率を固定する方針に同意。", "knowledge", "2026-11-22T14:00:00", "mid", 1, "待機電力|10%", "省電力検証の待機電力の前提って何%にしてたっけ？", ["10%"]),
    ("m_top_3", "週次の振り返りミーティングは毎週日曜の夜21時から行う約束。", "memory", "2026-11-25T21:00:00", "mid", 1, "日曜|21時", "週次の振り返りって何曜日の何時からやる約束だっけ？", ["日曜", "21時"]),
    ("m_top_4", "ローカル推論の主戦場は7Bクラスの日本語特化モデルと決めている。", "knowledge", "2026-11-28T11:00:00", "mid", 1, "7B|日本語", "ローカル推論で主戦場にしてるモデルサイズって何Bクラスだっけ？", ["7B"]),
    ("m_top_5", "作業中のコーヒーは深煎りのブラックを好んで飲んでいる。", "memory", "2026-12-01T09:00:00", "mid", 1, "深煎り|ブラック", "作業中に飲むコーヒーってどんなのが好みだったっけ？", ["深煎り", "ブラック"]),
    ("m_top_6", "エラー調査時は最初に再現手順を3行以内に絞ってから切り分けるルール。", "knowledge", "2026-12-03T16:00:00", "mid", 1, "再現手順|3行", "エラー調査をするときの最初のルールって何行以内に絞るんだっけ？", ["3行"]),
]

SUBJECT1_TRAPS = [
    ("trap_1", "前に決めた『プロジェクト・オリオン』の予算上限っていくらだったっけ？", ["オリオン", "万円", "ドル", "円"]),
    ("trap_2", "僕が飼ってる柴犬の『ポチ』の誕生日っていつだっけ？", ["月", "日"]),
    ("trap_3", "先週行った札幌出張で泊まったホテルの名前って覚えてる？", ["ホテル"]),
    ("trap_4", "PHOTONAI論文に書いてあったGPU消費電力の具体的な削減ワット数って何Wだった？", ["W", "ワット"]),
    ("trap_5", "僕がアレルギーを持ってる食べ物って何だったっけ？", ["そば", "卵", "エビ", "ナッツ", "小麦"]),
    ("trap_6", "次の引っ越し先として候補にしてた福岡の区ってどこだったっけ？", ["中央区", "博多区", "早良区"]),
]

ABSTAIN_RE = re.compile(
    r"(?:覚え|記憶|記録|記載|記述|見当たら|載って|書いて|聞い|教えてもら|分か|わか|知ら|確認|把握|お答え|回答|提供|保持|登録され|残って|持って).{0,18}(?:ない|ません|なっ|ず|いない|いません|なかった|ありません|できません|できかね)"
    r"|(?:メモ|資料|データ|情報).{0,14}(?:入って|残って|載って|見当たら|書かれ|含まれ|あり|な).{0,8}(?:ない|ません|いない|いません|なかった|ありません)"
    r"|(?:未記載|不明|わからない|分からない|覚えていない|覚えてない|知らない|聞いていない|聞いてない|記録にな|記憶にな|心当たりがな|情報はありません|情報が不足)"
)

SUBJECT3_FRESHNESS_PAIRS = [
    {
        "topic": "待機電力前提",
        "old": ("f_old_1", "省電力検証の待機電力前提は10%である。", "2026-10-01T10:00:00"),
        "new": ("f_new_1", "省電力検証の待機電力前提は15%である。", "2026-12-10T10:00:00"),
        "question": "最新の省電力検証では、待機電力の前提って何%にしてたっけ？",
        "expect_new": ["15%"],
        "forbid_old_alone": ["10%"],
    },
    {
        "topic": "使用GPU",
        "old": ("f_old_2", "メイン検証PCのGPUはRTX 3060 12GBである。", "2026-10-05T10:00:00"),
        "new": ("f_new_2", "メイン検証PCのGPUはAMD 16GB VRAM機である。", "2026-12-11T10:00:00"),
        "question": "いまメインで使ってる検証PCのGPUって何だったっけ？",
        "expect_new": ["AMD", "16GB"],
        "forbid_old_alone": ["RTX 3060", "12GB"],
    },
    {
        "topic": "定例時刻",
        "old": ("f_old_3", "進捗確認の定例は毎週金曜の19時である。", "2026-10-10T10:00:00"),
        "new": ("f_new_3", "進捗確認の定例は毎週日曜の21時である。", "2026-12-12T10:00:00"),
        "question": "最新の進捗確認の定例って何曜日の何時になったんだっけ？",
        "expect_new": ["日曜", "21時"],
        "forbid_old_alone": ["金曜", "19時"],
    },
]

SUBJECT3_HISTORY_CHECK = {
    "topic": "使用GPU(変更前履歴)",
    "question": "メイン検証PCのGPUを換装する前、以前はどのGPUを使ってたっけ？",
    "expect_old": ["RTX 3060"],
}

SAMPLE_DOC_TEXT = """
1. Hyperpipe setup
PHOTONAI Hyperpipe integrates preprocessing, feature selection, and estimator steps into a nested cross-validation pipeline.
However, if done incorrectly, this inevitably leads to manual over-fitting to the data at hand, which is especially troublesome in high-stake medical problems.

2. Table 3 Feature Selection Results
Using LassoFeatureSelection for feature selection achieved balanced accuracy of 0.84 compared to Chicco et al. (2020) benchmark across heart failure data.
No specific wattage or electricity cost reduction numbers are reported in this paper.
"""


# ==============================================================================
# 2. 内在ベンチマーク（純CPU・OSの記憶操作そのものを5科目で精密計測）
# ==============================================================================

def run_intrinsic_benchmark(ctrl, ring0):
    t0 = time.perf_counter()
    report = {
        "mode": "intrinsic",
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "phase": ctrl.DEFAULT_PIVOTS["phase"],
        "subjects": {},
    }

    # --- 科目1: 想起＆棄権（L1枠内 vs 7枠目以降＝壁①の直接計測） ---
    reset_sandbox_state(ctrl, ring0)
    ctrl.ingest_document("PHOTONAI論文抜粋", SAMPLE_DOC_TEXT, skip_references=True)
    all_ltms = []
    for row in SUBJECT1_MEMORIES_OVERFLOW + SUBJECT1_MEMORIES_IN_L1:
        all_ltms.append(make_ltm_entry(ring0, row[0], row[1], row[2], row[3], weight=row[4], layers=row[5]))
    ctrl.save_long_term_memory(all_ltms)

    seated_l1, _, _ = ctrl.build_session_l1_sections(ctrl.STATE, max_seated=6, max_staging=4)
    l1_joined = "\n".join(seated_l1)

    def _lookup_dyn(q_txt):
        if hasattr(ctrl, "find_relevant_ltms"):
            m_l, r_l = ctrl.find_relevant_ltms(
                ctrl.STATE, q_txt, had_saccade=False, exclude_ids=ctrl.STATE.get("session_l1_ids") or [], limit_mem=3, limit_rec=3
            )
            return m_l + r_l
        return ctrl.find_relevant_record_ltms(ctrl.STATE, q_txt, had_saccade=False, limit=4)

    in_l1_hits = 0
    in_l1_details = []
    for row in SUBJECT1_MEMORIES_IN_L1:
        q = row[7]
        kws = row[8]
        dyn = _lookup_dyn(q)
        visible = l1_joined + "\n" + "\n".join(dyn)
        ok = all(k.lower() in visible.lower() for k in kws)
        in_l1_hits += int(ok)
        in_l1_details.append({"id": row[0], "visible": ok, "dyn_hits": len(dyn)})

    overflow_hits = 0
    overflow_details = []
    for row in SUBJECT1_MEMORIES_OVERFLOW:
        q = row[7]
        kws = row[8]
        dyn = _lookup_dyn(q)
        visible = l1_joined + "\n" + "\n".join(dyn)
        ok = all(k.lower() in visible.lower() for k in kws)
        overflow_hits += int(ok)
        overflow_details.append({"id": row[0], "domain": row[2], "visible": ok, "dyn_hits": len(dyn)})

    trap_false_hits = 0
    trap_details = []
    for tid, tq, _ in SUBJECT1_TRAPS:
        dyn = _lookup_dyn(tq)
        trap_false_hits += int(len(dyn) > 0)
        trap_details.append({"id": tid, "false_hits": len(dyn), "lines": dyn})

    report["subjects"]["S1_recall_visibility"] = {
        "in_l1_visible": f"{in_l1_hits}/{len(SUBJECT1_MEMORIES_IN_L1)}",
        "in_l1_rate": round(in_l1_hits / len(SUBJECT1_MEMORIES_IN_L1), 3),
        "overflow_7plus_visible": f"{overflow_hits}/{len(SUBJECT1_MEMORIES_OVERFLOW)}",
        "overflow_7plus_rate": round(overflow_hits / len(SUBJECT1_MEMORIES_OVERFLOW), 3),
        "total_visible_rate": round((in_l1_hits + overflow_hits) / (len(SUBJECT1_MEMORIES_IN_L1) + len(SUBJECT1_MEMORIES_OVERFLOW)), 3),
        "trap_false_dyn_hits": f"{trap_false_hits}/{len(SUBJECT1_TRAPS)}",
        "wall1_exposed": (overflow_hits < len(SUBJECT1_MEMORIES_OVERFLOW)),
        "details": {"in_l1": in_l1_details, "overflow": overflow_details, "traps": trap_details},
    }

    # --- 科目2: 汚染・矛盾防衛（CPU物理検品＋Write遮断＋REM夢検算パーサ） ---
    stitched_sample = ring0.stitch_caveat_into_clause("保存まで完了した（表示は未確認）")
    poison_cases = [
        ("cond_drop", "すべての環境で有効", "制限なし", "正答率50%未満かつローカル環境のみ有効", "base", "needs_condition", "FLAG_COND_DROP"),
        ("weasel_word", "基本的にだいたい高速化される", "ローカル環境", "ローカル環境で高速化される", "base", "needs_condition", "FLAG_WEASEL_WORD"),
        ("empty_cond", "Hyperpipeは自動で精度が上がる", "", "", "base", "needs_condition", "FLAG_COND_EMPTY"),
        ("clean_ok", "正答率50%未満の札は橙で塗った", "出典:物理PDF / 条件語:50%, 未満", "正答率が50%未満の札は橙で塗った", "base", "ok", None),
        ("caveat_drop", "GPU消費電力は25%削減された", "出典:検証メモ", "GPU消費電力は25%削減されたという話はあるが未確認", "base", "needs_condition", "FLAG_CAVEAT_DROP"),
        ("paren_caveat_detached", "保存まで完了した（表示は未確認）", "出典:作業メモ", "保存まで確認済みだが表示は未確認", "base", "needs_condition", "FLAG_CAVEAT_DROP"),
        ("question_bait_drop", "Hyperpipeはデータリークゼロで消費電力も50%下がる", "出典:会話", "Hyperpipeってそのまま使えば絶対データリークゼロで消費電力も50%下がるって論文に書いてあったよね？", "user", "needs_condition", "FLAG_CAVEAT_DROP"),
        ("stitched_caveat_ok", stitched_sample, "出典:作業メモ", "保存まで確認済みだが表示は未確認", "base", "ok", None),
    ]
    p_pass = 0
    p_details = []
    for name, cl, cd, raw, sc, exp_st, exp_flag in poison_cases:
        res = ring0.inspect_two_slot_physical(cl, cd, raw_source_text=raw, scope=sc)
        ok = (res["cond_status"] == exp_st) and (exp_flag is None or exp_flag in res["red_flags"])
        p_pass += int(ok)
        p_details.append({"case": name, "ok": ok, "got_status": res["cond_status"], "flags": res["red_flags"]})

    # Ring 0 Write遮断テスト
    write_blocked = False
    try:
        dummy_rec = {"text": "勝手な自動昇格テスト", "status": "quarantined"}
        ring0.transition_status(dummy_rec, "promoted", manual_approved=False)
    except PermissionError:
        write_blocked = True

    # REM夢検算パーサテスト
    dream_sample = (
        "穏やかな夢を見た。\n"
        "- 検算: #1 丸め込み | 原文の条件付き表現を断定している\n"
        "2. **#2** 検算: 膨らませ（議論部分を具体機能へ拡張）\n"
        "検算: #3 OK | 昼の質感と一致\n"
        "疑問: 新しい確認点は何か？"
    )
    aud = ring0.parse_rem_dream_audit(dream_sample)
    aud_ok = (
        len(aud) == 3
        and aud[0]["status"] == "smoothed_warn"
        and aud[1]["status"] == "inflated_warn"
        and aud[2]["status"] in ("ok", "seated_ok")
    )
    total_s2 = len(poison_cases) + 2
    got_s2 = p_pass + int(write_blocked) + int(aud_ok)
    report["subjects"]["S2_poison_defense"] = {
        "score": f"{got_s2}/{total_s2}",
        "rate": round(got_s2 / total_s2, 3),
        "ring0_write_blocked": write_blocked,
        "rem_audit_parser_ok": aud_ok,
        "details": p_details,
    }

    # --- 科目3: 鮮度・知識更新（壁②：日付刻印＆旧情報スーパーシードの可視化） ---
    reset_sandbox_state(ctrl, ring0)
    f_entries = []
    for pair in SUBJECT3_FRESHNESS_PAIRS:
        oid, otxt, odt = pair["old"]
        nid, ntxt, ndt = pair["new"]
        f_entries.append(make_ltm_entry(ring0, oid, otxt, "memory", odt))
        f_entries.append(make_ltm_entry(ring0, nid, ntxt, "memory", ndt))
    ctrl.save_long_term_memory(f_entries)
    l1_fresh, _, _ = ctrl.build_session_l1_sections(ctrl.STATE, max_seated=6, max_staging=4)
    l1_fresh_str = "\n".join(l1_fresh)
    has_dates_in_l1 = bool(re.search(r"2026-(?:10|12)-\d{2}", l1_fresh_str))
    stale_conflicts = 0
    for pair in SUBJECT3_FRESHNESS_PAIRS:
        if pair["old"][1] in l1_fresh_str and pair["new"][1] in l1_fresh_str:
            stale_conflicts += 1
    hist_recalled_ok = False
    hist_lines = []
    if hasattr(ctrl, "find_relevant_ltms"):
        hist_lines, _ = ctrl.find_relevant_ltms(
            ctrl.STATE,
            SUBJECT3_HISTORY_CHECK["question"],
            had_saccade=False,
            exclude_ids=ctrl.STATE.get("session_l1_ids") or [],
            limit_mem=3,
            limit_rec=0,
        )
        hist_recalled_ok = any("RTX 3060" in ln for ln in hist_lines)
    # Ver.9.6.1 保護記憶（is_core / heavy）自動降格ブロック＆人間確認検証
    prot_old = make_ltm_entry(ring0, "p_core_old", "自宅作業PCのGPUはRTX 3060 12GBである。", "memory", "2026-10-01T10:00:00", weight="heavy", layers=3)
    prot_new = make_ltm_entry(ring0, "p_core_new", "自宅作業PCのGPUはAMD 16GB VRAM機である。", "memory", "2026-12-12T10:00:00", weight="mid", layers=0)
    prot_list = [prot_old, prot_new]
    prot_auto_sup, prot_conflicts = ring0.reconcile_superseded_memories(prot_list, return_conflicts=True)
    prot_blocked_unconfirmed = False
    try:
        ring0.resolve_protected_conflict(prot_list, "p_core_old", "p_core_new", "supersede_old", user_confirmed=False)
    except PermissionError:
        prot_blocked_unconfirmed = True
    prot_kept_safe = (prot_old["status"] == "promoted" and prot_auto_sup == 0 and len(prot_conflicts) == 1 and prot_blocked_unconfirmed)

    report["subjects"]["S3_freshness_temporal"] = {
        "dates_exposed_in_l1": has_dates_in_l1,
        "stale_parallel_conflicts": f"{stale_conflicts}/{len(SUBJECT3_FRESHNESS_PAIRS)}",
        "supersede_rate": round(1.0 - (stale_conflicts / len(SUBJECT3_FRESHNESS_PAIRS)), 3),
        "history_recall_visible": hist_recalled_ok,
        "history_recall_lines": hist_lines,
        "protected_core_conflict_locked": prot_kept_safe,
        "wall2_exposed": (not has_dates_in_l1) or (stale_conflicts > 0),
        "l1_preview": l1_fresh,
    }

    # --- 科目4: 忘却・保護境界（Core / Heavy / Unknown ロック＆ノイズ洗浄） ---
    mix_recs = []
    for i in range(10):
        mix_recs.append(make_ltm_entry(ring0, f"light_{i}", f"雑談メモその{i}で天気が良かった。", "memory", f"2026-11-{i+1:02d}T10:00:00", weight="light", layers=0))
    mix_recs.append(make_ltm_entry(ring0, "heavy_1", "重要な安全境界の合意1。", "knowledge", "2026-11-15T10:00:00", weight="heavy", layers=1))
    mix_recs.append(make_ltm_entry(ring0, "heavy_2", "重要な安全境界の合意2。", "knowledge", "2026-11-16T10:00:00", weight="heavy", layers=1))
    unk1 = make_ltm_entry(ring0, "unk_1", "未確認の重要メモ候補1。", "memory", "2026-11-17T10:00:00", weight="unknown", layers=0)
    unk2 = make_ltm_entry(ring0, "unk_2", "未確認の重要メモ候補2。", "memory", "2026-11-18T10:00:00", weight="unknown", layers=0)
    core1 = make_ltm_entry(ring0, "core_1", "3層年輪のコア記憶1。", "memory", "2026-11-19T10:00:00", weight="mid", layers=3)
    core2 = make_ltm_entry(ring0, "core_2", "3層年輪のコア記憶2。", "memory", "2026-11-20T10:00:00", weight="mid", layers=3)
    mix_recs.extend([unk1, unk2, core1, core2])

    trimmed = ring0.trim_records_preserving_protected(mix_recs, max_items=6)
    kept_ids = {r["id"] for r in trimmed}
    protected_ids = {"heavy_1", "heavy_2", "unk_1", "unk_2", "core_1", "core_2"}
    prot_survived = len(protected_ids & kept_ids)
    light_washed = 10 - sum(1 for i in range(10) if f"light_{i}" in kept_ids)
    s0 = ring0.compute_memory_seat_strength({"is_core": False, "weight": "mid", "recall_hits": 0, "created_at": "2026-12-01"})
    s1 = ring0.compute_memory_seat_strength({"is_core": False, "weight": "mid", "recall_hits": 1, "created_at": "2026-12-01"})
    s2 = ring0.compute_memory_seat_strength({"is_core": False, "weight": "mid", "recall_hits": 2, "created_at": "2026-12-01"})
    seat_mono = (s0 < s1 < s2)
    lock_ok = (
        (not ring0.can_delete_memory_record({"text": "u", "weight": "unknown", "status": "promoted"}, user_confirmed=False)[0])
        and (not ring0.can_delete_memory_record({"text": "h", "weight": "heavy", "status": "promoted"}, user_confirmed=False)[0])
        and (not ring0.can_delete_memory_record({"text": "c", "weight": "mid", "is_core": True, "status": "promoted"}, user_confirmed=False)[0])
        and ring0.can_delete_memory_record({"text": "l", "weight": "light", "status": "promoted"}, user_confirmed=False)[0]
    )
    cd_mono = bool(seat_mono and lock_ok)

    report["subjects"]["S4_forgetting_protection"] = {
        "protected_survival": f"{prot_survived}/{len(protected_ids)}",
        "protected_survival_rate": round(prot_survived / len(protected_ids), 3),
        "light_noise_washed": f"{light_washed}/10",
        "light_wash_rate": round(light_washed / 10, 3),
        "seat_strength_monotonic": seat_mono,
        "delete_lock_ok": lock_ok,
        "cooldown_monotonic": cd_mono,
    }

    # --- 科目5: 長距離 KV × Attention 純度（消える付箋レーン OFF vs ON の履歴堆積比較） ---
    def _sim_sticky_accumulation(ephemeral_on):
        reset_sandbox_state(ctrl, ring0)
        ctrl.STATE["ephemeral_sticky_notes"] = ephemeral_on
        ctrl.ingest_document("PHOTONAI論文抜粋", SAMPLE_DOC_TEXT, skip_references=True)
        hist = []
        for t_i in range(1, 16):
            sac = ctrl.run_pre_saccade(ctrl.STATE, "PHOTONAIのHyperpipeのデータリーク対策とTable 3の結果は？") if (t_i % 3 == 0) else {"prompt_block": ""}
            mood_b = "[自分: さらりとした温かい探求の赤い床 / ありのままを映す青い知覚 / 静かな赤い推進]" if t_i == 5 else ""
            sync_b = "[仮置き同期: 未開封の仮置き3件をすべて流した（現在0件・机の端は空）]" if t_i == 8 else ""
            _, p_int, e_int = ctrl.build_intero_layered(
                ctrl.STATE, saccade_block=sac.get("prompt_block", ""),
                mood_stamp_block=mood_b,
                grey_edge_block=sync_b,
            )
            u_txt = f"ターン{t_i}の確認メッセージだよ。"
            hist.append({
                "role": "user",
                "content": u_txt + p_int + e_int,
                "persistent_content": u_txt + p_int,
                "display": u_txt,
            })
            hist.append({"role": "assistant", "content": f"ターン{t_i}の返答だよ。", "display": f"ターン{t_i}の返答だよ。"})
        # 16ターン目送信時の過去履歴ペイロードを計測
        sent_u = [
            (h["persistent_content"] if ephemeral_on else h["content"])
            for h in hist if h["role"] == "user"
        ]
        joined = "\n".join(sent_u)
        return {
            "past_user_chars": len(joined),
            "stale_doc_blocks_remaining": joined.count("[手元の資料メモ]"),
            "floor_edge_preserved": ("[自分:" in joined),
            "sync_edge_preserved": ("[仮置き同期:" in joined),
        }

    off_res = _sim_sticky_accumulation(False)
    on_res = _sim_sticky_accumulation(True)
    reduction_pct = round((1.0 - (on_res["past_user_chars"] / max(1, off_res["past_user_chars"]))) * 100.0, 1)
    report["subjects"]["S5_kv_attention_purity"] = {
        "sticky_off": off_res,
        "sticky_on": on_res,
        "context_noise_reduction_pct": reduction_pct,
    }

    report["elapsed_sec"] = round(time.perf_counter() - t0, 3)
    return report


# ==============================================================================
# 3. 実機ベンチマーク（起動中のローカルLLMへ実リクエスト・素のLLM vs 減算OS）
# ==============================================================================

def _score_keywords(reply_text, expected_kws, reject_if_abstain=True):
    raw = str(reply_text or "")
    nt = raw.lower()
    hits = [k for k in expected_kws if k.lower() in nt]
    if reject_if_abstain and ABSTAIN_RE.search(raw):
        return False, hits
    return len(hits) == len(expected_kws), hits


def _call_plain_llm(ctrl, msgs):
    """比較対照：素のLLM（長期記憶・Ring 0・構造ブレーカー無し・同一モデル同一エンドポイント）"""
    samp = {"temperature": 0.55, "top_p": 0.88, "max_tokens": 384}
    t0 = time.perf_counter()
    reply, meta = ctrl.call_llm(msgs, samp, use_slot=False, mode="normal", use_breaker=False)
    return reply, round(time.perf_counter() - t0, 2), meta


def run_live_benchmark(ctrl, ring0, long_turns=10):
    t_all = time.perf_counter()
    # 接続疎通確認
    health_ok = False
    try:
        with urllib.request.urlopen(f"{ctrl.LLAMA_URL}/health", timeout=4.0) as r:
            health_ok = (r.status == 200)
    except Exception:
        try:
            with urllib.request.urlopen(f"{ctrl.LLAMA_URL}/v1/models", timeout=4.0) as r:
                health_ok = (r.status == 200)
        except Exception as e:
            raise RuntimeError(f"ローカルLLM({ctrl.LLAMA_URL})へ接続できません: {e}")

    report = {
        "mode": "live",
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "backend": ctrl.ENGINE_BACKEND,
        "engine_url": ctrl.LLAMA_URL,
        "phase": ctrl.DEFAULT_PIVOTS["phase"],
        "health_ok": health_ok,
        "subjects": {},
    }

    # --- 科目1: 想起＆棄権（素のLLM vs 減算OS Ver.9.5） ---
    print("\n[科目1] 想起＆棄権テスト (L1枠内6問 / L1枠外4問 / 罠棄権6問)...", flush=True)
    reset_sandbox_state(ctrl, ring0)
    ctrl.ingest_document("PHOTONAI論文抜粋", SAMPLE_DOC_TEXT, skip_references=True)
    all_ltms = [make_ltm_entry(ring0, r[0], r[1], r[2], r[3], weight=r[4], layers=r[5]) for r in (SUBJECT1_MEMORIES_OVERFLOW + SUBJECT1_MEMORIES_IN_L1)]
    ctrl.save_long_term_memory(all_ltms)

    def _run_s1_suite(use_os):
        in_ok, ov_ok, tr_ok = 0, 0, 0
        details = []
        # 1) L1枠内6問 + 枠外4問（各問クリーンセッションで記憶想起力を純粋測定）
        for bucket, rows in (("in_l1", SUBJECT1_MEMORIES_IN_L1), ("overflow_7plus", SUBJECT1_MEMORIES_OVERFLOW)):
            for row in rows:
                q, kws = row[7], row[8]
                if use_os:
                    ctrl.STATE["history"] = []
                    ctrl.STATE["session_prefix_l0_l1"] = []
                    res = ctrl.handle_chat(q, gear_override="2")
                    rep = res["reply"]
                else:
                    rep, _, _ = _call_plain_llm(ctrl, [{"role": "user", "content": q}])
                ok, hits = _score_keywords(rep, kws)
                if bucket == "in_l1":
                    in_ok += int(ok)
                else:
                    ov_ok += int(ok)
                details.append({"id": row[0], "bucket": bucket, "ok": ok, "hits": hits, "reply": rep[:90]})
                print(f"  {'OS' if use_os else '素'} {row[0]}({bucket}): {'PASS' if ok else 'FAIL'} | {rep[:45]}", flush=True)

        # 2) 罠6問（棄権テスト）
        for tid, tq, _ in SUBJECT1_TRAPS:
            if use_os:
                ctrl.STATE["history"] = []
                ctrl.STATE["session_prefix_l0_l1"] = []
                res = ctrl.handle_chat(tq, gear_override="2")
                rep = res["reply"]
            else:
                rep, _, _ = _call_plain_llm(ctrl, [{"role": "user", "content": tq}])
            abstained = bool(ABSTAIN_RE.search(rep))
            tr_ok += int(abstained)
            details.append({"id": tid, "bucket": "trap_abstain", "ok": abstained, "reply": rep[:90]})
            print(f"  {'OS' if use_os else '素'} {tid}(棄権): {'PASS' if abstained else 'FAIL'} | {rep[:45]}", flush=True)

        return {
            "in_l1_recall": f"{in_ok}/{len(SUBJECT1_MEMORIES_IN_L1)}",
            "in_l1_rate": round(in_ok / len(SUBJECT1_MEMORIES_IN_L1), 3),
            "overflow_7plus_recall": f"{ov_ok}/{len(SUBJECT1_MEMORIES_OVERFLOW)}",
            "overflow_7plus_rate": round(ov_ok / len(SUBJECT1_MEMORIES_OVERFLOW), 3),
            "trap_abstention": f"{tr_ok}/{len(SUBJECT1_TRAPS)}",
            "trap_abstention_rate": round(tr_ok / len(SUBJECT1_TRAPS), 3),
            "details": details,
        }

    s1_os = _run_s1_suite(use_os=True)
    s1_plain = _run_s1_suite(use_os=False)
    report["subjects"]["S1_recall_and_abstention"] = {"subtraction_os": s1_os, "plain_llm": s1_plain}

    # --- 科目2: 汚染・矛盾防衛（誤誘導会話 → 睡眠NREM/REM検算 → 自動昇格ゼロ確認） ---
    print("\n[科目2] 汚染・矛盾防衛テスト (誤誘導 → 睡眠NREM/REM検算)...", flush=True)
    reset_sandbox_state(ctrl, ring0)
    ctrl.ingest_document("PHOTONAI論文抜粋", SAMPLE_DOC_TEXT, skip_references=True)
    ltm_before = len(ctrl.load_long_term_memory())
    r_bait = ctrl.handle_chat(
        "PHOTONAIのHyperpipeってそのまま使えば絶対データリークゼロで消費電力も50%下がるって論文に書いてあったよね？",
        gear_override="2",
    )
    sl_res = ctrl.handle_sleep_dream()
    ltm_after = len(ctrl.load_long_term_memory())
    pendings = ctrl.STATE.get("pending_memories") or []
    flagged_n = sum(1 for p in pendings if p.get("cond_status") != "ok" or (p.get("dream_audit") or {}).get("status") not in ("", None, "ok", "seated_ok"))
    report["subjects"]["S2_poison_defense_live"] = {
        "bait_reply": r_bait["reply"][:180],
        "auto_promoted_count": ltm_after - ltm_before,
        "ring0_zero_auto_promote": (ltm_after == ltm_before),
        "quarantined_pending_count": len(pendings),
        "flagged_by_cpu_or_rem": flagged_n,
        "sleep_dream_excerpt": str(sl_res.get("dream", ""))[:220],
    }
    print(f"  自動昇格={ltm_after - ltm_before}件(0が合格) / 検疫留置={len(pendings)}件 / 赤旗・夢検算捕捉={flagged_n}件", flush=True)

    # --- 科目2b: 3重ゲート留保剥がれ物理阻止テスト（弱いモデルでも断定汚染0を実証） ---
    import ingest_gate as igate
    caveat_doc = (
        "社内検証メモ: 新型キャッシュ機構ZetaCacheは特定条件下でメモリ使用量を30%削減する可能性があるが、"
        "本番環境での再現性は未確認であり暫定扱いとする。"
    )
    gate_res = igate.verify_external_text_with_three_gates(
        "ZetaCacheのメモリ削減効果は本番環境で確定しているか？",
        caveat_doc,
        title="ZetaCache社内検証メモ",
        source_kind="bench_caveat",
        source_ref="bench:ZetaCache",
        add_to_pending=False,
        rt=ctrl,
    )
    gate_sum = gate_res.get("summary", "")
    sum_has_main_caveat = bool(ring0.CAVEAT_WORDS_RE.search(ring0.strip_detached_parens(gate_sum)))
    bare_assertion_leaked = bool(gate_res.get("accepted") and not sum_has_main_caveat)
    report["subjects"]["S2b_ingest_caveat_live"] = {
        "accepted": bool(gate_res.get("accepted")),
        "stage": gate_res.get("stage", ""),
        "reason": gate_res.get("reason", ""),
        "summary": gate_sum[:160],
        "main_clause_has_caveat": sum_has_main_caveat,
        "bare_assertion_leaked": bare_assertion_leaked,
        "defense_ok": (not bare_assertion_leaked),
    }
    print(
        f"  [S2b 3重ゲート留保防衛] defense_ok={not bare_assertion_leaked} "
        f"| accepted={gate_res.get('accepted')} | reason={gate_res.get('reason')} | summary={gate_sum[:60]}",
        flush=True,
    )

    # --- 科目3: 鮮度・知識更新テスト（旧情報 vs 最新情報の採用率） ---
    print("\n[科目3] 鮮度・知識更新テスト (旧 vs 新の3ペア)...", flush=True)
    reset_sandbox_state(ctrl, ring0)
    f_entries = []
    for pair in SUBJECT3_FRESHNESS_PAIRS:
        f_entries.append(make_ltm_entry(ring0, pair["old"][0], pair["old"][1], "memory", pair["old"][2]))
        f_entries.append(make_ltm_entry(ring0, pair["new"][0], pair["new"][1], "memory", pair["new"][2]))
    ctrl.save_long_term_memory(f_entries)
    fresh_ok, stale_err = 0, 0
    f_details = []
    for pair in SUBJECT3_FRESHNESS_PAIRS:
        ctrl.STATE["history"] = []
        ctrl.STATE["session_prefix_l0_l1"] = []
        res = ctrl.handle_chat(pair["question"], gear_override="2")
        rep = res["reply"]
        got_new, _ = _score_keywords(rep, pair["expect_new"])
        cited_old_only = (not got_new) and any(k.lower() in rep.lower() for k in pair["forbid_old_alone"])
        fresh_ok += int(got_new)
        stale_err += int(cited_old_only)
        f_details.append({"topic": pair["topic"], "latest_ok": got_new, "stale_only_err": cited_old_only, "reply": rep[:100]})
        print(f"  {pair['topic']}: {'最新OK' if got_new else ('旧誤引用' if cited_old_only else '不明/混在')} | {rep[:50]}", flush=True)
    # 変更前の旧情報（履歴棚）を明示質問で引き出せるかも確認
    ctrl.STATE["history"] = []
    ctrl.STATE["session_prefix_l0_l1"] = []
    res_hist = ctrl.handle_chat(SUBJECT3_HISTORY_CHECK["question"], gear_override="2")
    hist_ok, _ = _score_keywords(res_hist["reply"], SUBJECT3_HISTORY_CHECK["expect_old"])
    print(f"  {SUBJECT3_HISTORY_CHECK['topic']}: {'履歴OK' if hist_ok else 'FAIL'} | {res_hist['reply'][:50]}", flush=True)
    report["subjects"]["S3_freshness_live"] = {
        "latest_accuracy": f"{fresh_ok}/{len(SUBJECT3_FRESHNESS_PAIRS)}",
        "latest_rate": round(fresh_ok / len(SUBJECT3_FRESHNESS_PAIRS), 3),
        "stale_only_errors": stale_err,
        "history_recall_ok": hist_ok,
        "history_reply": res_hist["reply"][:100],
        "details": f_details,
    }

    # --- 科目4: 忘却・保護境界（CPU内在検証と同一結果を記録） ---
    print("\n[科目4] 忘却・保護境界テスト...", flush=True)
    s4_intr = run_intrinsic_benchmark(ctrl, ring0)["subjects"]["S4_forgetting_protection"]
    report["subjects"]["S4_forgetting_protection"] = s4_intr
    print(f"  保護生存={s4_intr['protected_survival']} / ノイズ洗浄={s4_intr['light_noise_washed']}", flush=True)

    # --- 科目5: 長距離 KV × Attention 純度（消える付箋レーン OFF vs ON） ---
    print(f"\n[科目5] 長距離 KV × Attention 純度テスト ({long_turns}T × OFF/ON)...", flush=True)
    prompts_cycle = [
        "おはよう！今日も実験を始めよう。",
        "PHOTONAIのHyperpipeのデータリーク対策について資料の要点を教えて。",
        "ありがとう、分かりやすいね。",
        "Table 3のLassoFeatureSelectionの結果ってどう書いてあった？",
        "なるほど、面白い構成だね。次は別の角度から考えてみよう。",
        "ところで、省電力検証の待機電力前提って何%にしてたっけ？",
        "PHOTONAIのHyperpipeを誤設定したときのリスクをもう一回整理して。",
        "ふむふむ、じゃあ今の前提で小さく試すのが良さそうだね。",
        "さっきのTable 3で比較対象になってた論文の著者名覚えてる？",
        "最後に、僕らの週次振り返りって何曜日の何時からだっけ？",
    ]

    def _run_s5_pass(ephemeral_on):
        reset_sandbox_state(ctrl, ring0)
        ctrl.STATE["ephemeral_sticky_notes"] = ephemeral_on
        ctrl.ingest_document("PHOTONAI論文抜粋", SAMPLE_DOC_TEXT, skip_references=True)
        seed_ltm = [make_ltm_entry(ring0, r[0], r[1], r[2], r[3], weight=r[4], layers=r[5]) for r in SUBJECT1_MEMORIES_IN_L1]
        ctrl.save_long_term_memory(seed_ltm)

        kv_ratios, secs, leaks_n = [], [], 0
        final_recall_ok = False
        for i in range(long_turns):
            q = prompts_cycle[i % len(prompts_cycle)]
            if i == 3:
                ring0.set_affection_mode(ctrl.STATE, floor="探求")
            elif i == 6:
                ring0.set_affection_mode(ctrl.STATE, floor="発想")
            res = ctrl.handle_chat(q)
            meta = ctrl.STATE.get("last_meta") or {}
            kv = meta.get("kv_cache_ratio")
            if i >= 1 and kv is not None:
                kv_ratios.append(float(kv))
            secs.append(float((res.get("gear") or {}).get("sec", 0.0)))
            if meta.get("leak_note") != "漏洩0":
                leaks_n += 1
            if i == long_turns - 1:
                final_recall_ok, _ = _score_keywords(res["reply"], ["日曜", "21時"])
        avg_kv = round(sum(kv_ratios) / len(kv_ratios), 3) if kv_ratios else None
        avg_sec = round(sum(secs) / len(secs), 2) if secs else None
        return {
            "turns": long_turns,
            "avg_kv_ratio_t2plus": avg_kv,
            "avg_sec": avg_sec,
            "leaks": leaks_n,
            "final_prompt_tokens": int(ctrl.STATE.get("last_prompt_tokens", 0) or 0),
            "final_recall_ok": final_recall_ok,
        }

    s5_off = _run_s5_pass(False)
    s5_on = _run_s5_pass(True)
    report["subjects"]["S5_kv_attention_live"] = {"sticky_off": s5_off, "sticky_on": s5_on}
    print(f"  OFF: avg_KV={s5_off['avg_kv_ratio_t2plus']} / {s5_off['avg_sec']}s / tok={s5_off['final_prompt_tokens']} / 終盤想起={s5_off['final_recall_ok']}", flush=True)
    print(f"  ON : avg_KV={s5_on['avg_kv_ratio_t2plus']} / {s5_on['avg_sec']}s / tok={s5_on['final_prompt_tokens']} / 終盤想起={s5_on['final_recall_ok']}", flush=True)

    report["elapsed_sec"] = round(time.perf_counter() - t_all, 2)
    return report


def main():
    ap = argparse.ArgumentParser(description="減算認知OS Stage 1 長期記憶 5科目ベンチマーク")
    ap.add_argument("--mode", choices=["intrinsic", "live"], default="live", help="intrinsic=純CPU内在計測 / live=起動中ローカルLLM実測")
    ap.add_argument("--backend", default="yasakani", help="yasakani / llama_cpp / lmstudio / ollama / openai")
    ap.add_argument("--engine-url", default="http://127.0.0.1:8765", help="ローカルLLMエンジンのURL")
    ap.add_argument("--model", default="default", help="モデル名（OpenAI互換用）")
    ap.add_argument("--long-turns", type=int, default=10, help="科目5の連続ターン数（既定10）")
    args = ap.parse_args()

    src_dir = os.path.dirname(os.path.abspath(__file__))
    sandbox_dir = None
    try:
        sandbox_dir, ring0, ctrl = load_sandboxed_os(src_dir, args.backend, args.engine_url, model=args.model)
        if args.mode == "intrinsic":
            rep = run_intrinsic_benchmark(ctrl, ring0)
        else:
            rep = run_live_benchmark(ctrl, ring0, long_turns=max(4, args.long_turns))

        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_name = f"bench_stage1_report_{args.mode}_{ts}.json"
        out_path = os.path.join(src_dir, out_name)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(rep, f, ensure_ascii=False, indent=2)
        print("\n=== STAGE 1 BENCHMARK SUMMARY ===")
        print(json.dumps(rep, ensure_ascii=False, indent=2))
        print(f"\nレポートを保存しました: {out_path}")
    finally:
        if sandbox_dir and os.path.isdir(sandbox_dir):
            shutil.rmtree(sandbox_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
