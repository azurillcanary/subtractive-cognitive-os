"""純粋減算コア既定の無介入拡張（NullExtension）"""
import os
import time


class NullExtension:
    name = "core"
    label = "純粋減算コア (既定・NullExtension / 1パス+T3睡眠)"

    def select_gear(self, clean_text, turn_mode, forced_gear, manual, *, greet_re=None, ring0=None):
        return 2, "純粋減算コア(1パス固定)", False

    def calc_sampling(self, ans, st=None, mode="normal", *, opt_max_tok=None, drift_home=0.0, ring0=None):
        if mode == "sleep":
            if self.name == "core" and os.environ.get("ENGINE_BACKEND", "").strip().lower() == "yasakani":
                return {
                    "temperature": 0.35,
                    "top_p": 0.85,
                    "max_tokens": opt_max_tok,
                    "enable_thinking": True,
                    "thinking_budget": 512,
                    "min_answer_tokens": 256,
                }
            return {"temperature": 0.35, "top_p": 0.85, "max_tokens": opt_max_tok}
        if mode == "dream":
            return {"temperature": 0.88, "top_p": 0.94, "max_tokens": opt_max_tok}
        if mode == "verify":
            return {"temperature": 0.20, "top_p": 0.85, "max_tokens": opt_max_tok}
        core_t = float(os.environ.get("CORE_TEMPERATURE", "0.70"))
        core_p = float(os.environ.get("CORE_TOP_P", "0.90"))
        return {"temperature": core_t, "top_p": core_p, "max_tokens": opt_max_tok}

    def apply_stance_sampling(self, samp, stance_mode):
        out = dict(samp) if isinstance(samp, dict) else {}
        out.pop("enable_thinking", None)
        out.pop("thinking_budget", None)
        out.pop("min_answer_tokens", None)
        return out

    def build_ephemeral_valve(self, st, gear_num=2, has_gap_mirror=False, *, get_identity_cfg=None, ring0=None):
        return "", "off", "", ""

    def pick_auto_stance(self, work, *, user_text, image_base64, gear_num, manual_override, prev_stance_mode, prefix_msgs_pre, call_llm, ring0):
        return bool(manual_override)

    def build_stance_lens(self, work, *, stance_switched, ring0):
        return "base", ""

    def decorate_user_turn(self, work, *, persistent_user_body, ephemeral_intero, ephemeral_lens_block, gap_mirror_block, gear_num, get_identity_cfg, ring0):
        lead = (ephemeral_intero or "").lstrip("\n")
        live = f"{lead}\n\n{persistent_user_body}" if lead else persistent_user_body
        return live, live, live, "off", "", ""

    def apply_throat_shutter(self, work, *, reply, tm, allowed_parts, has_image, gear_num, prefix_msgs, live_user_content, samp, valve_delivery, valve_requested, get_identity_cfg, call_llm, ring0):
        return reply, tm, valve_delivery, valve_requested

    def _run_material_nrem(self, work, *, nrem_material, call_llm, calc_sampling):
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
        return sl_out

    def run_nrem_sleep(self, work, *, nrem_material, call_llm, calc_sampling):
        fold_idx_sl = int(work.get("photon_fold_idx", 0) or 0)
        pref_sl = [
            {"role": m["role"], "content": m["content"]}
            for m in (work.get("session_prefix_l0_l1") or [])
            if isinstance(m, dict) and m.get("role") and m.get("content") is not None
        ]
        hist_sl = [
            {"role": h["role"], "content": h["content"]}
            for h in (work.get("history") or [])[fold_idx_sl:]
            if isinstance(h, dict) and h.get("role") in ("user", "assistant") and h.get("content") is not None
        ]
        if hist_sl:
            t3_prompt = (
                "（睡眠整理・NREM）ここまでのやり取りから、共通書庫へ残すべき確認済みの事実・合意事項だけを最大2件、"
                "必ず以下の2行ペア形式で出力してください（前置き・JSON禁止）。\n"
                "CLAIM: 結論1行（50文字前後）\n"
                "COND: 成立条件・対象・数値前提・限定語1行（省略不可）\n"
                "未確認の推測をやむを得ず残す場合のみ CLAIM の先頭に「[推測] 」を付けてください。"
            )
            t0 = time.perf_counter()
            sl_out, t3_tm = call_llm(
                pref_sl + hist_sl + [{"role": "user", "content": t3_prompt}],
                calc_sampling(work["ans"], work, "sleep"),
                use_slot=True,
                mode="sleep",
            )
            sec = time.perf_counter() - t0
            kv = (t3_tm or {}).get("cache_n") if isinstance(t3_tm, dict) else None
            pin = (t3_tm or {}).get("prompt_tokens") if isinstance(t3_tm, dict) else None
            print(f"[CORE-SLEEP-T3] 末尾一発抽出完了 ({sec:.2f}s / cached={kv} / in={pin})", flush=True)
            return sl_out
        return self._run_material_nrem(work, nrem_material=nrem_material, call_llm=call_llm, calc_sampling=calc_sampling)

    def run_rem_dream(self, work, *, recent_ltm_texts, pending_block, resolved_block, thorn_block, cross_block, audit_targets, now_iso, call_llm, calc_sampling, ring0):
        return "（純粋減算コア: T3末尾一発抽出のみ実行・REM夢コール省略）"
    def refine_frozen_prefix(self, prefix_msgs, st, *, get_identity_cfg=None):
        """純粋減算コアL0: 質問攻めを避け、自分の実感をぽんと添える並走アンカーへ整える"""
        if not isinstance(prefix_msgs, list):
            return prefix_msgs
        ic = get_identity_cfg(st) if callable(get_identity_cfg) else {}
        ucall = str((ic or {}).get("user_call") or "先輩").strip()
        out = []
        for idx, m in enumerate(prefix_msgs):
            if not isinstance(m, dict):
                out.append(m)
                continue
            nm = dict(m)
            c = str(nm.get("content") or "")
            if idx == 0 and nm.get("role") == "user":
                if self.name == "core" and os.environ.get("ENGINE_BACKEND", "").strip().lower() == "yasakani":
                    _waku = "" if "わくわく" in c else "わくわく"
                    _edge_txt = f" / すみきった青い知覚で物事の趣を掬い、{_waku}連想を広げて実感を添える]"
                else:
                    _edge_txt = " / ふわりと自分の実感をぽんと添えて並走する]"
                c = c.replace(" / しっくり結ぶ / すぱっと切る]", _edge_txt)
            elif nm.get("role") == "assistant":
                if c.strip() == f"承知しました、{ucall}。":
                    c = f"うん、わかったよ、{ucall}！なんだか今日はあったかい飲み物でも欲しくなる空気だね。"
                elif c.startswith(f"承知しました、{ucall}。"):
                    c = c.replace(f"承知しました、{ucall}。", f"うん、わかったよ、{ucall}！", 1)
                    c = c.replace("確認しています。", "ちゃんと覚えてるよ。今日もゆるっと隣で付き合うね。")
            nm["content"] = c
            out.append(nm)
        return out
