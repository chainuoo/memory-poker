/* Firebase Realtime Database 어댑터
   방 하나를 "프레즌스" 방식으로 동기화한다: 플레이어마다 rooms/<코드>/players/<내 키> 노드 하나를 쓰고,
   같은 방의 players 전체를 구독한다. 연결이 끊기면 서버가 내 노드를 지운다(onDisconnect).

   SDK 버전은 아래 세 import의 숫자를 같이 바꾸면 된다. 로딩이 안 되면 12.19.0으로 내려서 시도해 본다. */
import { initializeApp } from 'https://www.gstatic.com/firebasejs/13.2.0/firebase-app.js';
import { getAuth, signInAnonymously } from 'https://www.gstatic.com/firebasejs/13.2.0/firebase-auth.js';
import { getDatabase, ref, set, remove, get, onValue, onDisconnect } from 'https://www.gstatic.com/firebasejs/13.2.0/firebase-database.js';
import { firebaseConfig } from './firebase-config.js';

const err = (code, msg) => Object.assign(new Error(msg || code), { code });
const PLACEHOLDER = /^(여기|YOUR_)/i;

function configured(c) {
  return !!(c && typeof c === 'object' && c.apiKey && c.databaseURL
    && !PLACEHOLDER.test(String(c.apiKey)) && !PLACEHOLDER.test(String(c.databaseURL)));
}

/* 설정 확인, Firebase 초기화, 익명 로그인. 실패하면 error.code가 있는 Error를 던진다. */
export async function createNet() {
  if (!configured(firebaseConfig)) throw err('not_configured');
  const app = initializeApp(firebaseConfig);
  const auth = getAuth(app);
  if (typeof auth.authStateReady === 'function') await auth.authStateReady();
  const user = auth.currentUser || (await signInAnonymously(auth)).user;
  const db = getDatabase(app);
  return { join: (code, opts) => joinRoom(db, user.uid, code, opts || {}) };
}

async function joinRoom(db, uid, code, opts) {
  if (!/^[A-Z2-9]{5}$/.test(code)) throw err('bad_code');
  const base = 'rooms/' + code + '/players';

  /* 방 만들기: 같은 코드에 방장이 이미 있으면 거절한다 */
  if (opts.create) {
    const v = (await get(ref(db, base))).val();
    if (v && Object.values(v).some(p => p && p.role === 'host')) throw err('code_taken');
  }

  /* 같은 브라우저의 탭 두 개가 서로 다른 플레이어가 되도록 키에 탭 번호를 붙인다 */
  const key = uid + '-' + Math.random().toString(36).slice(2, 8);
  const meRef = ref(db, base + '/' + key);
  let mine = {};      // 내 프레즌스
  let remote = {};    // 서버에 있는 players 전체
  let armed = false;  // 프레즌스를 한 번이라도 올렸는지
  let left = false;
  const handlers = new Set();
  const connHandlers = new Set();
  let online = true;

  const clean = o => {
    const r = {};
    for (const k in o) if (o[k] !== null && o[k] !== undefined) r[k] = o[k];
    return r;
  };
  const list = () => {
    const all = { ...remote };
    if (armed) all[key] = mine; // 내 쪽은 방금 바꾼 로컬 값을 우선한다
    return Object.keys(all).sort().map(k => ({
      peer: k, isMe: k === key, sameTab: k === key, kind: 'viewer', guest: false, by: null,
      presence: all[k] || {}, updatedAt: 0
    }));
  };
  const notify = () => {
    const change = { peers: list(), joined: [], left: [], updated: [] };
    handlers.forEach(h => { try { h(change); } catch (e) { console.error(e); } });
  };

  const unsubPlayers = onValue(ref(db, base), snap => { remote = snap.val() || {}; notify(); },
    e => console.error('players 구독 실패', e));

  /* 연결이 다시 붙으면 내 노드와 끊김 처리 등록을 다시 올린다 */
  const unsubConn = onValue(ref(db, '.info/connected'), snap => {
    online = snap.val() === true;
    connHandlers.forEach(h => { try { h(online); } catch (e) { console.error(e); } });
    if (online && armed && !left) {
      onDisconnect(meRef).remove().catch(() => {});
      set(meRef, clean(mine)).catch(() => {});
    }
  });

  async function presence(patch) {
    if (left) return;
    for (const k in patch) {
      if (patch[k] === null || patch[k] === undefined) delete mine[k]; else mine[k] = patch[k];
    }
    const first = !armed;
    armed = true;
    notify();
    if (first) await onDisconnect(meRef).remove();
    await set(meRef, clean(mine));
  }

  async function leave() {
    if (left) return;
    left = true;
    handlers.clear();
    connHandlers.clear();
    unsubPlayers();
    unsubConn();
    try { await remove(meRef); await onDisconnect(meRef).cancel(); } catch (e) { /* 이미 끊김 */ }
  }

  return {
    presence,
    leave,
    peers: list,
    onConnection(h) { connHandlers.add(h); return () => connHandlers.delete(h); },
    onPeers(h) {
      handlers.add(h);
      queueMicrotask(() => { if (handlers.has(h)) h({ peers: list(), joined: list(), left: [], updated: [] }); });
      return () => handlers.delete(h);
    }
  };
}
