'use strict';
const byId = id => document.getElementById(id);
let revision = 0;
let validated = null;
let initial = null;
function status(message, error = false) {
  byId('status').textContent = message;
  byId('status').classList.toggle('error', error);
}
function invalidate() {
  revision += 1;
  validated = null;
  byId('download').disabled = true;
  byId('seed-preview').textContent = '待校验 / Pending validation';
  byId('result-policy').textContent = '待校验 / Pending validation';
  status('修改尚未校验。Apply 使用左侧设置；读取 JSON 使用文本中的设置。');
}
function show(result) {
  validated = result.config_text;
  byId('config-text').value = result.config_text;
  byId('seed').value = result.seed;
  byId('seed-mode').value = result.seed_mode;
  byId('max-attempts').value = result.max_attempts;
  byId('seed-preview').textContent = result.preview.join(' → ') +
    (Number(result.total_games) > result.preview.length ? ' → … → ' + result.last_seed : '');
  byId('result-policy').textContent = result.result_policy === 'last_configured_attempt'
    ? '最终只看第 ' + result.final_attempt_index + ' / ' + result.max_attempts +
      ' 个 attempt；每个 attempt ' + result.games_per_attempt + ' 局，共 ' + result.total_games +
      ' 局。最终 attempt 的全部局按 ' + result.attempt_score_aggregation +
      ' 聚合；此前 attempts 仅供练习和历史。Only the last configured attempt counts.'
    : '旧版 0.1 配置：单局结果。应用跨局设置后会显式升级为 0.2。Legacy 0.1: single-episode result.';
  byId('download').disabled = false;
  status('配置校验通过。未启动游戏，未调用模型。');
}
async function preview(applyControls) {
  invalidate();
  const current = revision;
  const request = {config_text: byId('config-text').value};
  if (applyControls) Object.assign(request, {seed: byId('seed').value,
    seed_mode: byId('seed-mode').value, max_attempts: byId('max-attempts').value});
  status('Validating / 校验中…');
  try {
    const response = await fetch('/api/preview', {method: 'POST',
      headers: {'Content-Type': 'application/json'}, body: JSON.stringify(request)});
    const result = await response.json();
    if (current !== revision) return;
    if (!response.ok) throw new Error(result.error || 'Validation failed');
    show(result);
  } catch (error) {
    if (current === revision) status(error.message, true);
  }
}
byId('controls').addEventListener('submit', event => {event.preventDefault(); preview(true);});
for (const id of ['seed', 'seed-mode', 'max-attempts', 'config-text']) byId(id).addEventListener('input', invalidate);
byId('read-json').addEventListener('click', () => preview(false));
byId('reset').addEventListener('click', () => {invalidate(); if (initial) show(initial);});
byId('import-file').addEventListener('change', async event => {
  const file = event.target.files[0];
  if (!file) return;
  invalidate();
  const current = revision;
  try {
    if (file.size > 1048576) throw new Error('Config must be at most 1 MiB.');
    const text = await file.text();
    if (current !== revision) return;
    byId('config-text').value = text;
    await preview(false);
  } catch (error) {if (current === revision) status(error.message, true);}
  finally {event.target.value = '';}
});
byId('download').addEventListener('click', () => {
  if (!validated) return;
  const url = URL.createObjectURL(new Blob([validated], {type: 'application/json'}));
  const link = document.createElement('a');
  link.href = url; link.download = 'evaluation-config.json';
  document.body.appendChild(link); link.click(); link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
});
fetch('/api/config').then(response => {
  if (!response.ok) throw new Error('Configuration unavailable');
  return response.json();
}).then(result => {initial = result; if (revision === 0) show(result);})
  .catch(error => status(error.message, true));
