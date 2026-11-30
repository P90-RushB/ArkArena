const byId = (id) => document.getElementById(id);
const canvas = byId('board');
const ctx = canvas.getContext('2d');
const range = byId('scrubber');
const moveList = byId('moves');
const seats = {black: '黑方', white: '白方'};
let match;
let step = 0;
let following = true;

function drawBoard() {
  const size = match?.size ?? 15;
  const width = canvas.width;
  const margin = 63;
  const gap = (width - 2 * margin) / (size - 1);
  const at = (i) => margin + gap * i;
  const moves = match?.moves.slice(0, step) ?? [];
  const lastMove = moves.at(-1);
  ctx.fillStyle = '#e5bf83';
  ctx.fillRect(0, 0, width, width);
  ctx.strokeStyle = '#65472e';
  ctx.lineWidth = 1.8;
  ctx.fillStyle = '#63452d';
  ctx.font = '18px system-ui';
  ctx.textAlign = 'center';
  ctx.textBaseline = 'middle';
  ctx.beginPath();
  for (let i = 0; i < size; i++) {
    ctx.moveTo(at(i), margin);
    ctx.lineTo(at(i), width - margin);
    ctx.moveTo(margin, at(i));
    ctx.lineTo(width - margin, at(i));
    ctx.fillText(String(i), at(i), 26);
    ctx.fillText(String(i), 26, at(i));
  }
  ctx.stroke();
  for (const [x, y] of [[3, 3], [3, 11], [7, 7], [11, 3], [11, 11]]) {
    ctx.beginPath();
    ctx.arc(at(x), at(y), 4, 0, 2 * Math.PI);
    ctx.fill();
  }
  for (const move of moves) {
    const x = at(move.x), y = at(move.y);
    const black = move.seat === 'black';
    ctx.beginPath();
    ctx.arc(x, y, gap * .43, 0, 2 * Math.PI);
    const color = ctx.createRadialGradient(x - 7, y - 8, 0, x, y, gap * .54);
    color.addColorStop(0, black ? '#535766' : '#fffdf7');
    color.addColorStop(1, black ? '#171b22' : '#e2d6bf');
    ctx.fillStyle = color;
    ctx.fill();
    ctx.strokeStyle = black ? '#181a1f' : '#8d785e';
    ctx.stroke();
  }
  if (lastMove) {
    ctx.fillStyle = lastMove.seat === 'black' ? '#f4c57d' : '#93452f';
    ctx.beginPath();
    ctx.arc(at(lastMove.x), at(lastMove.y), 5, 0, 2 * Math.PI);
    ctx.fill();
  }
  canvas.setAttribute('aria-label', lastMove
    ? `五子棋棋盘，第 ${step} 手，${seats[lastMove.seat]}落子于 ${lastMove.x}, ${lastMove.y}`
    : '五子棋空棋盘');
}

function showStep() {
  const count = match?.moves.length ?? 0;
  const old = moveList.querySelector('[aria-current]');
  old?.removeAttribute('aria-current');
  moveList.children[step - 1]?.firstChild.setAttribute('aria-current', 'step');
  byId('position').textContent = `第 ${step} / ${count} 手`;
  range.max = count;
  range.value = step;
  range.disabled = count === 0;
  byId('prev').disabled = step === 0;
  byId('next').disabled = step === count;
  byId('latest').disabled = following;
  drawBoard();
  window.ArenaCommentary.showThrough(following ? null : step);
}

function jump(target) {
  step = Math.max(0, Math.min(target, match?.moves.length ?? 0));
  following = step === match?.moves.length;
  showStep();
}

function appendMoves(moves) {
  for (let i = moveList.children.length; i < moves.length; i++) {
    const move = moves[i];
    const item = document.createElement('li');
    const button = document.createElement('button');
    button.type = 'button';
    button.setAttribute('aria-label', `第 ${i + 1} 手，${seats[move.seat]} ${move.x}, ${move.y}`);
    const number = document.createElement('span');
    number.className = 'move-number';
    number.textContent = i + 1;
    const stone = document.createElement('i');
    stone.className = `stone ${move.seat}`;
    const location = document.createElement('span');
    location.textContent = `(${move.x}, ${move.y})`;
    button.append(number, stone, location);
    button.addEventListener('click', () => jump(i + 1));
    item.append(button);
    moveList.append(item);
  }
  byId('empty-history').hidden = moves.length > 0;
}

function render(data) {
  match = data;
  const result = data.winner ? `${seats[data.winner]}获胜` : '和棋';
  const status = {waiting: '等待选手就绪', playing: '对局进行中', finished: result, interrupted: '对局已中断'};
  byId('status').textContent = status[data.status];
  byId('status').dataset.state = data.status;
  for (const seat of Object.keys(seats)) {
    byId(`${seat}-name`).textContent = data.names?.[seat] || seats[seat];
    byId(seat).classList.toggle('active', data.turn === seat);
    byId(`${seat}-status`).textContent = data.turn === seat ? '轮到落子'
      : data.winner === seat ? '获胜' : data.status === 'waiting'
        ? (data.ready.includes(seat) ? '已就绪' : '等待入座') : seats[seat];
  }
  const previousCount = moveList.children.length;
  appendMoves(data.moves);
  if (following) step = data.moves.length;
  window.ArenaCommentary.update(data);
  showStep();
  if (following && data.moves.length !== previousCount) moveList.scrollTop = moveList.scrollHeight;
}

async function refresh() {
  try {
    const response = await fetch('/api/match', {cache: 'no-store'});
    if (!response.ok) throw new Error('unavailable');
    render(await response.json());
    byId('connection').hidden = true;
  } catch {
    byId('connection').hidden = false;
    if (!match) byId('status').textContent = '重连中';
  }
  if (match?.status !== 'finished' && match?.status !== 'interrupted') setTimeout(refresh, 850);
}

byId('prev').addEventListener('click', () => jump(step - 1));
byId('next').addEventListener('click', () => jump(step + 1));
byId('latest').addEventListener('click', () => jump(match.moves.length));
range.addEventListener('input', () => jump(Number(range.value)));
showStep();
refresh();
