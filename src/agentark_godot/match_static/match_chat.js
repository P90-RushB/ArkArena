(() => {
  const byId = (id) => document.getElementById(id);
  const replay = document.body.dataset.view === 'video';
  const standalone = replay || document.body.dataset.view === 'commentary';
  const watch = new URLSearchParams(location.hash.slice(1)).get('watch');
  const messages = byId('chat-messages');
  let state, step = null, events = [], fetching = false, refreshPending = false, denied = false, shown = '';

  function avatarFamily(model) {
    const name = (model || '').toLowerCase();
    if (/claude|anthropic/.test(name)) return 'claude';
    if (/gemini/.test(name)) return 'gemini';
    if (/deepseek/.test(name)) return 'deepseek';
    if (/qwen|qwq/.test(name)) return 'qwen';
    if (/doubao|seed[- ]/.test(name)) return 'doubao';
    if (/kimi|moonshot/.test(name)) return 'kimi';
    if (/grok/.test(name)) return 'grok';
    if (/gpt|openai|codex|\bo[134]\b/.test(name)) return 'gpt';
    return 'generic';
  }

  function element(tag, className, label) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (label) node.textContent = label;
    return node;
  }

  function avatar(model, agent) {
    const node = element('span', 'avatar');
    node.setAttribute('aria-hidden', 'true');
    setAvatar(node, model);
    if (replay && node.dataset.family === 'generic' && /\d+$/.test(agent)) {
      node.textContent = agent.match(/\d+$/)[0];
    }
    return node;
  }

  function setAvatar(node, model) {
    const family = avatarFamily(model);
    if (node.dataset.family === family) return;
    node.dataset.family = family;
    if (state.avatars?.[family]) {
      const image = element('img');
      image.src = '/avatars/' + family + '.png';
      image.alt = '';
      node.replaceChildren(image);
    } else {
      node.textContent = model ? (family === 'generic' ? model : family).slice(0, 2).toUpperCase() : '·';
    }
  }

  function drawCredits(data) {
    const panel = byId('avatar-credits');
    const list = byId('avatar-credit-list');
    const families = new Set(Object.values(data.models || {}).map(avatarFamily));
    const credits = [...families].map((family) => data.avatars?.[family]).filter((item) => item?.artist);
    panel.hidden = credits.length === 0;
    if (!credits.length || list.childElementCount) return;
    for (const credit of credits) {
      const row = element('li');
      const label = credit.artist + (credit.license ? ' · ' + credit.license : '');
      if (typeof credit.source === 'string' && credit.source.startsWith('https://')) {
        const link = element('a', '', label);
        link.href = credit.source;
        link.target = '_blank';
        link.rel = 'noopener noreferrer';
        row.append(link);
      } else {
        row.textContent = label;
      }
      list.append(row);
    }
  }

  function drawRoster(data) {
    drawCredits(data);
    if (standalone) {
      const roster = byId('commentary-players');
      if (roster.childElementCount) return;
      for (const [agent, model] of Object.entries(data.models || {})) {
        const card = element('div', 'player');
        const identity = element('div', 'identity');
        identity.append(element('strong', '', data.names?.[agent] || agent), element('small', '', model));
        card.append(avatar(model, agent), identity);
        roster.append(card);
      }
    } else {
      for (const seat of ['black', 'white']) {
        const model = data.models?.[seat];
        setAvatar(byId(seat + '-avatar'), model);
        byId(seat + '-model').textContent = model || '模型未标注';
      }
    }
  }

  function drawMessages() {
    if (!state) return;
    const visible = events.filter((event) => step === null || event.turn < step);
    const key = visible.map((event) => event.seq).join(',');
    byId('chat-empty').hidden = visible.length > 0;
    byId('chat-empty').textContent = denied ? '打开观众授权链接即可查看发言'
      : replay ? '暂无选手发言' : '等候选手发言';
    if (shown === key) return;
    const follow = messages.scrollHeight - messages.clientHeight - messages.scrollTop < 35;
    const rows = document.createDocumentFragment();
    for (const event of visible) {
      const model = state.models?.[event.agent];
      const name = state.names?.[event.agent] || ({ black: '黑方', white: '白方' }[event.agent]) || event.agent;
      const turn = '第 ' + (event.turn + 1) + ' 手前';
      const stamp = replay && event.turn === 0 ? '开赛前'
        : standalone ? '第 ' + event.game + ' 场 · 第 ' + (event.turn + 1) + ' 步前' : turn;
      const row = element('li', 'chat-message');
      const content = element('div');
      const header = element('header');
      header.append(element('strong', '', name), element('small', '', stamp));
      content.append(header, element('p', '', event.text));
      row.append(avatar(model, event.agent), content);
      rows.append(row);
    }
    messages.replaceChildren(rows);
    if (follow) messages.scrollTop = messages.scrollHeight;
    shown = key;
  }

  async function readMessages() {
    if (fetching) {
      refreshPending = true;
      return;
    }
    fetching = true;
    try {
      const headers = watch ? { Authorization: 'Bearer ' + watch } : {};
      const response = await fetch('/api/commentary', { headers, cache: 'no-store' });
      denied = response.status === 401;
      if (denied) events = [];
      if (response.ok) events = (await response.json()).events;
      drawMessages();
    } catch {
      // Keep the last verified feed while the spectator reconnects.
    } finally {
      fetching = false;
      if (refreshPending) {
        refreshPending = false;
        readMessages();
      }
    }
  }

  function update(data) {
    state = data;
    drawRoster(data);
    const visibility = data.commentary_visibility || 'off';
    byId('commentary-panel').hidden = visibility === 'off';
    if (visibility === 'off') return;
    byId('chat-visibility').textContent = visibility === 'spectators' ? '仅观众可见' : '观众与选手可见';
    readMessages();
  }

  window.ArenaCommentary = {
    update,
    showThrough(turn) {
      step = turn;
      drawMessages();
    },
  };
  if (standalone && !replay) {
    async function refresh() {
      try {
        const response = await fetch('/api/match', { cache: 'no-store' });
        if (response.ok) update(await response.json());
      } catch {
        // Retry while the page remains open.
      }
      setTimeout(refresh, 850);
    }
    refresh();
  }
})();
