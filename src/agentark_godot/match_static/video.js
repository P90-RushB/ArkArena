(() => {
  const byId = (id) => document.getElementById(id);
  const video = byId('replay-video');
  const speed = byId('replay-speed');
  const error = byId('replay-error');

  function showError(message) {
    error.textContent = message;
    error.hidden = false;
  }

  function timestamp(seconds) {
    const tenths = Math.round(seconds * 10);
    const whole = Math.floor(tenths / 10);
    return Math.floor(whole / 60) + ':' + String(whole % 60).padStart(2, '0') + '.' + (tenths % 10);
  }

  video.addEventListener('error', () => showError('录像加载失败，请刷新页面重试。'));
  speed.addEventListener('change', () => { video.playbackRate = Number(speed.value); });

  async function loadReplay() {
    const response = await fetch('/api/match', { cache: 'no-store' });
    if (!response.ok) throw new Error('Unable to load replay details');
    const data = await response.json();
    byId('replay-title').textContent = data.video.title;
    byId('replay-result').textContent = data.video.result;
    window.ArenaCommentary.update(data);
    const list = byId('highlight-list');
    for (const { seconds, label } of data.video.highlights) {
      const row = document.createElement('li');
      const button = document.createElement('button');
      const time = document.createElement('span');
      time.textContent = timestamp(seconds);
      button.append(time, label);
      button.type = 'button';
      button.addEventListener('click', () => { video.currentTime = seconds; });
      row.append(button);
      list.append(row);
    }
    byId('replay-highlights').hidden = !list.childElementCount;
  }

  loadReplay().catch(() => showError('比赛信息加载失败，请刷新页面重试。'));
})();
