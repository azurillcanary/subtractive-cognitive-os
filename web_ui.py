"""Web UI templates for Subtractive Cognitive OS."""

DEV_HTML_PAGE = r"""<!doctype html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>減算認知OS 開発者テレメトリ＆記録室 (/dev)</title>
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
    <h1>減算認知OS 開発者テレメトリ＆記録室 (/dev) <span class="badge" id="engBadge">-</span> <span class="badge ok" id="syncBadge">自動同期ON</span></h1>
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
      <h2><span>実験ラベル＆検証トグル</span><span id="tagStatus" style="font-size:11px;color:#6ee7b7;"></span></h2>
      <div class="row">
        <span style="font-size:12px;color:#93a3bc;">実験ラベル:</span>
        <input id="expTagIn" type="text" placeholder="例: exp02_reverse_phase_mood" style="flex:1;min-width:160px;">
        <button type="button" onclick="saveExpTag()">ラベル適用</button>
      </div>
      <div class="row" style="margin-bottom:0;">
        <label style="font-size:12px;color:#cbd5e1;cursor:pointer;"><input id="devEarChk" type="checkbox" onchange="setMitsumeEar(this.checked)"> 耳の小脳 (Mitsume)</label>
        <label style="font-size:12px;color:#cbd5e1;cursor:pointer;"><input id="devAppendChk" type="checkbox" onchange="setAppendOnly(this.checked)"> 昼間無改ざん追記</label>
        <label style="font-size:12px;color:#cbd5e1;cursor:pointer;"><input id="devStickyChk" type="checkbox" onchange="setEphemeralSticky(this.checked)"> 消える付箋レーン（一時資料を履歴から蒸発）</label>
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

HTML_PAGE = r"""<!doctype html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>減算認知OS（Subtractive Cognitive OS）</title>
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


  .input-bar { display:flex; gap:8px; padding:10px 12px; border-top:1px solid var(--line); background:var(--card); }
  textarea, input[type="text"], select { border-radius:8px; border:1px solid var(--line); background:#11151d; color:var(--text); padding:7px 9px; font-size:13px; font-family:inherit; }
  .input-bar textarea { flex:1; resize:none; height:48px; }
  button { border:none; border-radius:8px; padding:8px 11px; cursor:pointer; font-weight:600; color:#fff; background:var(--acc); font-size:12px; }
  button:disabled { opacity:0.5; cursor:wait; }
  button.calm { background:var(--calm); color:#0b1f17; }
  button.warm { background:var(--warm); color:#231307; }
  button.sub { background:#2c364a; color:var(--text); }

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

  .meter { margin:6px 0; font-size:11.5px; }
  .meter-row { display:flex; justify-content:space-between; margin-bottom:3px; }
  .bar { height:7px; background:#0f131a; border-radius:4px; overflow:hidden; }
  .fill { height:100%; transition:width 0.35s; }
  .btns { display:grid; grid-template-columns:1fr 1fr; gap:7px; }
  .list { margin:0; padding:0; list-style:none; font-size:12px; color:#cdd6e6; line-height:1.5; display:flex; flex-direction:column; gap:6px; }
  .del-row { display:flex; justify-content:space-between; align-items:flex-start; gap:8px; background:#121620; border:1px solid #262f42; border-radius:7px; padding:6px 8px; }
  .del-txt { flex:1; word-break:break-word; }
  .act-pair { display:flex; gap:4px; flex-shrink:0; }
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
  .inline-act-wrap { align-self:flex-start; max-width:92%; }
  .inline-act-card { background:#182030; border:1px solid #3c4d6b; border-radius:10px; padding:9px 12px; display:flex; flex-direction:column; gap:6px; font-size:12px; color:#d8e3f5; }
  .inline-act-card.done { background:#152420; border-color:#2d5a4b; color:#bfead9; }
  .inline-act-row { display:flex; gap:6px; align-items:center; flex-wrap:wrap; }
  .inline-act-meta { font-size:11px; color:#94a3b8; }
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
      <span id="hdrTitle">減算認知OS</span>
      <span id="status" style="font-size:12px;color:#9aa7bd;">待機中</span>
    </header>
    <div id="log"></div>

    <!-- 自己紹介バー：AIの名前【】・呼ばれ方【】・赤い床の輪郭（女性的=愛着 / 男性的=愛護） -->
    <div id="genesisCard" style="display:none;margin:0 12px 8px;padding:11px 13px;background:#1a2234;border:1px solid #4c6ef5;border-radius:10px;font-size:12.5px;line-height:1.6;">
      <div style="font-weight:700;color:#dbeafe;margin-bottom:6px;">👋 自己紹介（L0輪郭の初期設定）</div>
      <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-bottom:6px;">
        <span>AIの名前</span>
        <input id="genAiName" type="text" value="" placeholder="例: AIの名前" style="width:92px;padding:5px 8px;">
        <span>呼ばれ方</span>
        <input id="genUserCall" type="text" value="" placeholder="例: あなたの呼び名" style="width:92px;padding:5px 8px;">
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
        </div>
        <div style="display:flex;align-items:center;gap:8px;margin-top:6px;">
          <div class="meter" style="flex:1;margin:0;">
            <div class="meter-row"><span id="feelText">疲労度（睡眠で回復）</span><span id="v_fat">-</span></div>
            <div class="bar"><div id="b_fat" class="fill" style="background:#9d7cf2;width:0%"></div></div>
          </div>
          <button style="white-space:nowrap;flex-shrink:0;padding:7px 11px;font-size:11.5px;" class="warm" onclick="doSleep()">🌙 睡眠＆夢を実行</button>
        </div>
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
        <h3><span>🧭 ユーザー記憶（自己3世代・最新参照）</span><span class="badge dyn" id="umBadge">0/3世代</span></h3>
        <div class="doc-form" style="margin-bottom:8px;">
          <div style="display:flex;gap:6px;">
            <input id="umAiName" type="text" placeholder="自分の名前" style="flex:1;">
            <input id="umUserCall" type="text" placeholder="相手の呼び方" style="flex:1;">
          </div>
          <input id="umFloor" type="text" placeholder="ありたい自分（床）例: のびのび温かい愛護の赤い床">
          <input id="umDistance" type="text" placeholder="相手との立ち位置（距離）例: 赤い色の温かくさっぱりとした距離（ほどよい間合い）">
          <div class="btns">
            <button type="button" class="calm" onclick="saveUserMemory('shift')">✨ 新世代として刻む</button>
            <button type="button" class="sub" onclick="saveUserMemory('edit')">✏️ 最新世代を修正</button>
          </div>
        </div>
        <ul class="list" id="umGenList"></ul>
      </div>

      <div class="card">
        <h3><span>引き継いでいる長期記憶</span><button type="button" class="mini-clear" onclick="clearAllMemory()">全消去</button></h3>
        <ul class="list" id="memList"></ul>
      </div>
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
    document.getElementById('hdrTitle').textContent = `${gen.ai_name} — 減算認知OS`;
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
  if (fb) fb.textContent = `視界: ${cl.fog_label || '-'}`;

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
  const um = st.user_memory || {active: [], archive: []};
  const umAct = um.active || [];
  const umLatest = umAct.length ? umAct[umAct.length - 1] : null;
  const umBadge = document.getElementById('umBadge');
  if (umBadge) {
    const archN = (um.archive || []).length;
    umBadge.textContent = `${umAct.length}/3世代` + (archN ? ` (過去${archN})` : '');
  }
  if (umLatest) {
    const _setIfIdle = (id, val) => {
      const el = document.getElementById(id);
      if (el && document.activeElement !== el) el.value = val || '';
    };
    _setIfIdle('umAiName', umLatest.ai_name);
    _setIfIdle('umUserCall', umLatest.user_call);
    _setIfIdle('umFloor', umLatest.floor);
    _setIfIdle('umDistance', umLatest.distance);
  }
  const umList = document.getElementById('umGenList');
  if (umList) {
    umList.innerHTML = '';
    if (!umAct.length) {
      umList.innerHTML = '<li style="color:#8b97ad;">まだ刻まれていません。上の欄から名前・床・立ち位置を保存できます。</li>';
    } else {
      umAct.slice().reverse().forEach((g, idx) => {
        const li = document.createElement('li'); li.className = 'del-row';
        const sp = document.createElement('span'); sp.className = 'del-txt';
        const tag = idx === 0 ? `★最新 第${g.gen}世代` : `${idx}代前 (第${g.gen}世代)`;
        sp.textContent = `${tag}｜名:${g.ai_name || '-'} / 呼:${g.user_call || '-'}\n床: ${g.floor || '(未設定)'}\n立ち位置: ${g.distance || '(未設定)'}`;
        sp.style.whiteSpace = 'pre-wrap';
        const btn = document.createElement('button'); btn.type = 'button'; btn.className = 'mini-del'; btn.textContent = '×';
        btn.onclick = () => deleteUserMemoryGen(g.gen);
        li.appendChild(sp); li.appendChild(btn); umList.appendChild(li);
      });
    }
  }
  const gSum = document.getElementById('genesisSummary');
  if (gSum) {
    if (umLatest) {
      gSum.textContent = `名前【${umLatest.ai_name || '未設定'}】／呼ばれ方【${umLatest.user_call || '未設定'}】\n床: ${umLatest.floor || lovePersona}\n立ち位置: ${umLatest.distance || '未設定（記憶・知識タブで設定可）'}`;
    } else {
      gSum.textContent = gen.completed
        ? `AIの名前【${gen.ai_name || '未設定'}】 ／ 呼ばれ方【${gen.user_call || '未設定'}】 ／ 赤い床【${lovePersona}】`
        : 'チャット欄下の「自己紹介」から名前・呼ばれ方・赤い床（愛着/愛護）を設定してください。';
    }
  }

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
    const hasSelfDreamCue = /(?:この夢|私自身|私の記憶|誰かの想像|創作物|名前|呼称|呼び方|境界線|宙吊り|距離感|アイデンティティ|刻印|守護|支配|気持ち|輪郭|赤い床|プリント|溶け)/.test(t);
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


async function saveUserMemory(mode) {
  const ai_name = (document.getElementById('umAiName').value || '').trim();
  const user_call = (document.getElementById('umUserCall').value || '').trim();
  const floor = (document.getElementById('umFloor').value || '').trim();
  const distance = (document.getElementById('umDistance').value || '').trim();
  setBusy(true, 'ユーザー記憶を保存中...');
  try {
    const r = await fetch('/api/user_memory/save', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({ai_name, user_call, floor, distance, mode})
    });
    const d = await r.json(); if (d.error) throw new Error(d.error);
    addMsg('sys', d.message); renderState(d.state, false);
  } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
}
async function deleteUserMemoryGen(genNo) {
  if (!confirm(`ユーザー記憶の第${genNo}世代を削除しますか？`)) return;
  setBusy(true, '削除中...');
  try {
    const r = await fetch('/api/user_memory/delete', {
      method: 'POST', headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({gen: genNo})
    });
    const d = await r.json(); if (d.error) throw new Error(d.error);
    renderState(d.state, false);
  } catch (e) { addMsg('sys', 'エラー: ' + e.message); } finally { setBusy(false, '待機中'); }
}
inputEl.addEventListener('keydown', e => { if (e.ctrlKey && e.key === 'Enter') sendChat(); });
init();
</script>
</body>
</html>"""
