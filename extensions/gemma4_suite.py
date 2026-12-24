"""Gemma 4 専用外付け拡張（Gemma4Suite）"""
import os
from .base import NullExtension


class Gemma4Suite(NullExtension):
    name = "gemma4"
    label = "Gemma4外付け拡張 ON (extensions.gemma4_suite.Gemma4Suite)"

    def select_gear(self, clean_text, turn_mode, forced_gear, manual, *, greet_re=None, ring0=None):
        if forced_gear == 1:
            return 1, "手動指定(⚡爆速即応・検索省略)", True
        if forced_gear == 2:
            return 2, "手動指定(🧭標準1パス鏡)", True
        t = (clean_text or "").strip()
        is_repair = any(rx.search(t) for rx in ring0.B1_CORRECTION_GROUPS.values())
        has_q = ("?" in t) or ("？" in t)
        if (not is_repair) and turn_mode != "tech" and len(t) <= 45 and (not has_q) and (turn_mode == "warm" or bool(greet_re.search(t))):
            return 1, "自動判定: 短文・挨拶位相 → ⚡爆速即応(検索省略)", False
        return 2, "自動判定: 標準1パス鏡（L0/L1凍結KV維持）", False

    def calc_sampling(self, ans, st=None, mode="normal", *, opt_max_tok=None, drift_home=0.0, ring0=None):
        if mode in ("sleep", "dream", "verify"):
            return super().calc_sampling(ans, st=st, mode=mode, opt_max_tok=opt_max_tok, drift_home=drift_home, ring0=ring0)
        drift_damp = fat_damp = b1_tb = b1_pb = 0.0
        base_temp, base_top_p = (0.56, 0.86)
        if isinstance(st, dict):
            base_temp, base_top_p, _ = ring0.compute_style_sampling_target(st)
            if (st.get("affection_axis") or {}).get("mode") == "ideate":
                base_temp += 0.06
            d_val = float((st.get("pivots") or {}).get("drift", drift_home) or 0.0)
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

    def build_ephemeral_valve(self, st, gear_num=2, has_gap_mirror=False, *, get_identity_cfg=None, ring0=None):
        ic = get_identity_cfg(st)
        cur_turn = int(st.get("turn_counter", 0) or 0)
        sn_cue, sn_cliff = ring0.consume_self_name_cue(st, turn_no=cur_turn, ai_name=ic.get("ai_name", ""), user_call=ic.get("user_call", ""))
        _gov = st.get("governor") or {}
        _raw_entries = _gov.get("last_valve_entries") or []
        base_lines = ring0.filter_emergency_valve_lines(_raw_entries)
        valve_lines = []
        if has_gap_mirror:
            valve_lines, vpin = ["ぴしっと青く口が閉じる"], ""
        else:
            if sn_cue and sn_cue not in valve_lines:
                valve_lines.append(sn_cue)
            for ln in base_lines:
                if ln and ln not in valve_lines:
                    valve_lines.append(ln)
            _has_b1 = any(isinstance(x, (tuple, list)) and len(x) >= 1 and str(x[0]) == "B1" for x in _raw_entries)
            vpin = "" if _has_b1 else (st.get("min_b1_state") or {}).get("volatile_pin", "")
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
        return text, "texture_cue", " / ".join(compact_list), sn_cliff

    def pick_auto_stance(self, work, *, user_text, image_base64, gear_num, manual_override, prev_stance_mode, prefix_msgs_pre, call_llm, ring0):
        auto_on = (
            (not manual_override)
            and (not bool(str(image_base64 or "").strip()))
            and (gear_num != 1)
            and (os.environ.get("ENGINE_AUTO_STANCE", "1").strip() != "0")
            and bool(str(user_text or "").strip())
        )
        switched = bool(manual_override)
        if auto_on:
            try:
                pick_q = (user_text or "").strip()
                pick_msgs = prefix_msgs_pre + [{"role": "user", "content": f"{pick_q}\n\n{ring0.SELF_PICK_TAIL}"}]
                raw_pick, _ = call_llm(
                    pick_msgs, {"temperature": 0.0, "top_p": 1.0, "max_tokens": 8},
                    use_slot=True, mode="normal", solo=False, gear_num=1,
                    use_breaker=False, grammar=ring0.SELF_PICK_GRAMMAR,
                )
                head = str(raw_pick or "")[:24]
                hits = [(head.find(k), v) for k, v in (("基準", "base"), ("探求", "explore"), ("発想", "ideate")) if head.find(k) >= 0]
                picked = min(hits)[1] if hits else ""
                if picked:
                    switched = (picked != prev_stance_mode)
                    ring0.set_affection_mode(work, mode=picked)
            except Exception as err:
                print(f"[AUTO-STANCE] skip: {err}", flush=True)
        return switched

    def build_stance_lens(self, work, *, stance_switched, ring0):
        mode_now = ring0.ensure_affection_state(work).get("mode", "base")
        lens = ring0.build_ephemeral_lens_block(work, mode=mode_now, switched=stance_switched)
        return mode_now, lens

    def decorate_user_turn(self, work, *, persistent_user_body, ephemeral_intero, ephemeral_lens_block, gap_mirror_block, gear_num, get_identity_cfg, ring0):
        lead = ephemeral_intero.lstrip("\n")
        live = f"{lead}\n\n{persistent_user_body}" if lead else persistent_user_body
        v_txt, v_deliv, v_req, sn_cliff = self.build_ephemeral_valve(
            work, gear_num=gear_num, has_gap_mirror=bool(gap_mirror_block),
            get_identity_cfg=get_identity_cfg, ring0=ring0,
        )
        tails = [b for b in (gap_mirror_block, v_txt) if b]
        base_body = live + ("\n\n" + "\n\n".join(tails) if tails else "")
        turn_body = f"{ephemeral_lens_block}\n\n{base_body}" if ephemeral_lens_block else base_body
        return live, turn_body, live, v_deliv, v_req, sn_cliff

    def apply_throat_shutter(self, work, *, reply, tm, allowed_parts, has_image, gear_num, prefix_msgs, live_user_content, samp, valve_delivery, valve_requested, get_identity_cfg, call_llm, ring0):
        if (not has_image) and gear_num != 1:
            ic_th = get_identity_cfg(work)
            hits = ring0.find_throat_ungrounded_claims(
                reply, "\n".join(allowed_parts),
                ignore_names=(ic_th.get("ai_name", ""), ic_th.get("user_call", ""), ic_th.get("ai_first_person", "")),
            )
            if hits:
                p2_valve = ring0.build_ring3_valve_block(["ぴしっと青く口が閉じる"], gear_num=gear_num)
                p2_body = f"{live_user_content}\n\n{p2_valve}"
                p2_samp = dict(samp) if isinstance(samp, dict) else samp
                if isinstance(p2_samp, dict):
                    if "temperature" in p2_samp:
                        p2_samp["temperature"] = min(float(p2_samp["temperature"]), 0.15)
                    if "top_p" in p2_samp:
                        p2_samp["top_p"] = min(float(p2_samp["top_p"]), 0.80)
                reply, tm = call_llm(
                    prefix_msgs + [{"role": "user", "content": p2_body}],
                    p2_samp, use_slot=True, mode="normal", solo=False, gear_num=gear_num,
                )
                valve_delivery, valve_requested = "texture_cue", "ぴしっと青く口が閉じる"
                if isinstance(tm, dict):
                    tm["throat_shutter"] = True
                    tm["throat_hits"] = hits[:3]
        return reply, tm, valve_delivery, valve_requested

    def run_nrem_sleep(self, work, *, nrem_material, call_llm, calc_sampling):
        return self._run_material_nrem(work, nrem_material=nrem_material, call_llm=call_llm, calc_sampling=calc_sampling)

    def run_rem_dream(self, work, *, recent_ltm_texts, pending_block, resolved_block, thorn_block, cross_block, audit_targets, now_iso, call_llm, calc_sampling, ring0):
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
                        + pending_block + resolved_block + thorn_block + cross_block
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
        for da in ring0.parse_rem_dream_audit(dr_out):
            p_idx = da["index_1"] - 1
            if 0 <= p_idx < len(audit_targets):
                target_p = audit_targets[p_idx]
                target_p["dream_audit"] = {"status": da["status"], "label": da["label"], "note": da["note"], "at": now_iso}
                if str(da.get("status") or "").strip() not in ring0.DREAM_AUDIT_OK_STATUSES:
                    target_p["cond_status"] = "needs_condition"
                    target_p["cond_note"] = f"🌙夢検算({da['label']}): {da['note']}"
                else:
                    target_p["cond_note"] = f"{target_p.get('cond_note', '')} / 🌙夢検算OK".strip(" /")
        return dr_out
    def refine_frozen_prefix(self, prefix_msgs, st, *, get_identity_cfg=None):
        return prefix_msgs
