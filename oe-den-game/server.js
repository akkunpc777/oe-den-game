'use strict';
require('dotenv').config();
const express = require('express');
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { Server } = require('socket.io');
const { Pool } = require('pg');

const PORT = Number(process.env.PORT || 3000);
const MIN_PLAYERS = 3;
let ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || '';
const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 8e6, cors: { origin: false } });
const rooms = new Map();
const adminSessions = new Map();
const loginAttempts = new Map();
const DATA_FILE = path.join(__dirname, 'server-data.json');
const BUILTIN_PROMPTS = [
  '巨大な図書館で迷子になったロボット',
  'パンケーキの上でキャンプする小人',
  '雲を釣り上げる釣り人',
  '歌う信号機',
  'スケートボードに乗るカメ',
  'お月見をする宇宙飛行士',
  '宝箱を守る小さなドラゴン',
  '空飛ぶ郵便ポスト',
  'アイスクリームの観覧車',
  '深海の水族館で働くペンギン',
  'ひまわり畑を走る列車',
  '魔法のじゅうたんで通学',
  '巨大なえんぴつの城',
  'お昼寝する山',
  '星を集めるねこ',
  'ジャングルの床屋さん',
  'おにぎり型の宇宙船',
  '雲の上のラーメン屋台',
  '虹を描く絵描き',
  '風船で空を旅する犬',
  '秘密の地下遊園地',
  '雪山で温泉に入るカピバラ',
  '本を読むサボテン',
  '月面でダンス大会',
  'チョコレートの噴水',
  '自転車に乗るタコ',
  '巨大な目覚まし時計',
  '海底にある郵便局',
  '流れ星を追いかけるキツネ',
  'お菓子でできた消防車',
  '森の中の小さな映画館',
  'ロケットを修理するハムスター',
  '雲を食べる掃除機',
  'ピザを運ぶUFO',
  '巨大なシャボン玉の中の街',
  '宝石を磨くモグラ',
  '空飛ぶ畳',
  '氷の上で料理するシロクマ',
  '音楽を奏でる貝殻',
  '砂漠の中の水族館',
  '巨大な目玉焼きの島',
  '風を操る風車',
  'お城を建てるビーバー',
  '虹色の滑り台',
  '宇宙で花火大会',
  'おしゃべりな自動販売機',
  '雲の上の秘密基地',
  '竹馬に乗るペンギン',
  '月を眺めるフクロウ',
  '巨大な時計塔の鳩',
  '海賊船のパン屋さん',
  'きのこの傘で雨宿り',
  '空を飛ぶ畑',
  'ロボットと散歩するおばけ',
  '水晶 の洞窟',
  'ジャムでできた山',
  '電車の運転士になった猫',
  '巨大な風船ガム',
  '星空のキャンプ場',
  '本の中に住む小さな町'
];
const DEFAULT_PERSISTENT = { bans: [], logs: [], prompts: [], reports: [], bugs: [], maintenance: false };
let persistent = { ...DEFAULT_PERSISTENT };
const dbPool = process.env.DATABASE_URL ? new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 5,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 10000
}) : null;
let persistenceQueue = Promise.resolve();
async function initPersistent() {
  if (dbPool) {
    const result = await dbPool.query('SELECT data FROM public.app_persistent_state WHERE id = 1');
    if (result.rows.length) {
      persistent = { ...DEFAULT_PERSISTENT, ...result.rows[0].data };
    } else {
      await dbPool.query(
        'INSERT INTO public.app_persistent_state (id, data) VALUES (1, $1::jsonb) ON CONFLICT (id) DO NOTHING',
        [JSON.stringify(persistent)]
      );
    }
    console.log('管理データをNeonから読み込みました。');
    return;
  }
  try {
    if (fs.existsSync(DATA_FILE)) persistent = { ...persistent, ...JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')) };
  } catch (e) { console.error('データ読み込み失敗:', e.message); }
}
function savePersistent() {
  const snapshot = JSON.stringify(persistent);
  if (dbPool) {
    persistenceQueue = persistenceQueue.then(() => dbPool.query(
      'INSERT INTO public.app_persistent_state (id, data, updated_at) VALUES (1, $1::jsonb, now()) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()',
      [snapshot]
    )).catch(e => console.error('Neonへの管理データ保存に失敗:', e.message));
    return persistenceQueue;
  }
  const tmp = DATA_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(persistent, null, 2));
  fs.renameSync(tmp, DATA_FILE);
  return Promise.resolve();
}
function logAdmin(action, detail) { persistent.logs.unshift({ id: crypto.randomUUID(), at: new Date().toISOString(), action, detail }); persistent.logs = persistent.logs.slice(0, 2000); savePersistent(); }
function cleanText(v, max = 80) { return String(v ?? '').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, max); }
function safeName(v) { return cleanText(v, 20) || 'プレイヤー'; }
function publicRoom(r) { return { code:r.code, ownerId:r.ownerId, ownerName:r.ownerName, kicked:[...(r.kickedNames||new Map())].map(([id,name])=>({id,name})), players:[...r.players.values()].map(p=>({id:p.id,name:p.name,avatar:p.avatar,color:p.color,isAdmin:p.isAdmin,connected:!!p.socketId})), locked:r.locked, status:r.status, settings:r.settings, promptProgress:r.promptSubmissions?.size||0, promptTotal:r.players.size, stage:r.stage == null ? null : r.stage + 1, totalStages:Math.max(0,(r.playerOrder?.length || 0)-1) }; }
function emitRoom(r) { io.to(r.code).emit('room:update', publicRoom(r)); }
function getRoom(socket) { const c=socket.data.roomCode; return c ? rooms.get(c) : null; }
function randomCode() { return String(100000 + crypto.randomInt(900000)); }
function uniqueCode(requested) { const c=String(requested||'').trim(); if(c && /^\d{4,8}$/.test(c) && !rooms.has(c)) return c; if(c) return null; let n; do n=randomCode(); while(rooms.has(n)); return n; }
function isAdmin(socket) { const token=socket.data.adminToken; const s=token&&adminSessions.get(token); if(!s||s.expires<Date.now()){if(token)adminSessions.delete(token);socket.data.adminToken=null;return false;} s.expires=Date.now()+30*60*1000; return true; }
function adminOnly(socket) { if(isAdmin(socket))return true; socket.emit('notice',{type:'error',message:'管理者認証が必要です。'}); return false; }
function banned(deviceId,name) { const now=Date.now(); return persistent.bans.some(b => (b.deviceId && b.deviceId===deviceId || b.nameKey && b.nameKey===String(name||'').toLowerCase()) && (b.permanent || b.until>now)); }
function removePlayerFromRoom(r, playerId, reason, end=true) {
  const p=r.players.get(playerId); if(!p)return;
  if(end && r.status==='playing') forceEnd(r, reason || '参加者が退出したためゲームを終了しました。');
  const s=p.socketId && io.sockets.sockets.get(p.socketId);
  if(s){s.emit('moderation:kicked',{reason:reason||'部屋から退出しました。',roomCode:r.code});s.leave(r.code);s.data.roomCode=null;}
  r.players.delete(playerId);
  if(r.players.size===0){rooms.delete(r.code);return;}
  emitRoom(r);
}
function destroyRoom(r,reason){ if(r.pendingAdminAction?.timer)clearTimeout(r.pendingAdminAction.timer); io.to(r.code).emit('room:closed',{reason}); for(const p of r.players.values()){const s=p.socketId&&io.sockets.sockets.get(p.socketId);if(s){s.leave(r.code);s.data.roomCode=null;}} if(r.timer)clearTimeout(r.timer); rooms.delete(r.code); }
function activeRoomAdmins(r){const out=[];for(const p of r.players.values()){if(!p.isAdmin||!p.socketId)continue;const s=io.sockets.sockets.get(p.socketId);if(s&&isAdmin(s))out.push({player:p,socket:s});}return out;}
function resetForReplay(r){if(r.timer)clearTimeout(r.timer);r.timer=null;r.status='lobby';r.promptSubmissions=new Map();r.chains=[];r.stage=-1;r.revealIndex=-1;r.finishReason='';r.stageSubmissions=new Set();r.pendingAdminAction=null;emitRoom(r);io.to(r.code).emit('game:replayReady',{room:publicRoom(r)});io.to(r.code).emit('notice',{type:'info',message:'再試合の準備ができました。ロビーに戻りました。'});}
function requestAdminApproval(r,action,requesterId){const admins=activeRoomAdmins(r);if(!admins.length)return false;if(r.pendingAdminAction?.timer)clearTimeout(r.pendingAdminAction.timer);const requestId=crypto.randomUUID();const pending={id:requestId,action,requesterId,adminIds:admins.map(x=>x.player.id)};pending.timer=setTimeout(()=>{if(r.pendingAdminAction?.id!==requestId)return;r.pendingAdminAction=null;io.to(r.code).emit('room:adminActionCancelled',{message:'管理者の確認が時間内に完了しなかったため、操作は実行されませんでした。'});},60000);r.pendingAdminAction=pending;for(const a of admins)a.socket.emit('room:adminApprovalRequest',{requestId,action,requesterName:r.players.get(requesterId)?.name||'部屋主',roomCode:r.code});io.to(r.code).emit('notice',{type:'info',message:action==='replay'?'管理者の再試合確認を待っています。':action==='reveal'?'管理者の絵の公開確認を待っています。':action==='finish'?'管理者のゲーム終了確認を待っています。':'管理者の部屋解散確認を待っています。'});return true;}
function resultPayload(r){ return {mode:r.settings?.gameMode||'normal',reason:r.finishReason||'', revealIndex:Number.isInteger(r.revealIndex)?r.revealIndex:-1, chains:r.chains||[], players:[...r.players.values()].map(p=>({id:p.id,name:p.name,avatar:p.avatar}))}; }
function advanceReveal(r){const total=(r.chains||[]).reduce((n,c)=>n+(c.drawings||[]).length,0);if(r.status!=='finished'||total===0)return false;r.revealIndex=Math.min((Number.isInteger(r.revealIndex)?r.revealIndex:-1)+1,total-1);io.to(r.code).emit('game:revealState',{revealIndex:r.revealIndex});return true;}
function forceEnd(r,reason){ if(r.status==='finished'||r.status==='lobby')return; if(r.timer)clearTimeout(r.timer); r.status='finished';r.finishReason=reason;io.to(r.code).emit('game:forcedEnd',{reason,results:resultPayload(r)});io.to(r.code).emit('game:results',resultPayload(r));emitRoom(r); }
function taskFor(r,playerId){ const n=r.playerOrder.length; const pIndex=r.playerOrder.indexOf(playerId); if(pIndex<0||n<2)return null; // Select the prompt by its author, not by Map insertion order. Prompt submissions can arrive in any order.
  const authorIndex=(pIndex-r.stage-1+n*2)%n; const authorId=r.playerOrder[authorIndex]; const promptIndex=r.chains.findIndex(chain=>chain.authorId===authorId); if(promptIndex<0)return null; const chain=r.chains[promptIndex]; return { promptIndex, prompt: r.stage===0 ? chain.prompt : null, previousDrawing:r.stage===0?null:chain.drawings[r.stage-1]?.drawing, previousDrawer:r.stage===0?null:chain.drawings[r.stage-1]?.drawerName, stage:r.stage+1,totalStages:Math.max(1,n-1),drawSeconds:r.settings.drawSeconds }; }
function sendStage(r){
  if(r.timer)clearTimeout(r.timer); r.stageSubmissions=new Set(); r.stageStartedAt=Date.now();r.stageDeadline=r.stageStartedAt+r.settings.drawSeconds*1000;
  for(const playerId of r.playerOrder){const p=r.players.get(playerId);const s=p?.socketId&&io.sockets.sockets.get(p.socketId);if(s)s.emit('game:drawStart',taskFor(r,playerId));}
  io.to(r.code).emit('game:stage',{stage:r.stage+1,total:r.playerOrder.length,deadline:r.stageDeadline});
  r.timer=setTimeout(()=>{if(r.status!=='playing')return;
    // Ask connected clients to submit the canvas as it exists at the deadline.
    io.to(r.code).emit('game:autoSubmitRequest',{stage:r.stage+1});
    // Disconnected/unresponsive clients are still advanced after a short grace period.
    r.timer=setTimeout(()=>{if(r.status!=='playing')return;for(const playerId of r.playerOrder){if(!r.stageSubmissions.has(playerId))submitDrawing(r,playerId,null,true);} },2500);
  },r.settings.drawSeconds*1000);
}
function submitDrawing(r,playerId,drawing,automatic=false){
  if(r.status!=='playing'||r.stageSubmissions.has(playerId))return;
  const task=taskFor(r,playerId); if(!task)return;
  const p=r.players.get(playerId); if(!p)return;
  const valid=typeof drawing==='string'&&drawing.startsWith('data:image/png;base64,')&&drawing.length<4_000_000?drawing:null;
  r.chains[task.promptIndex].drawings[r.stage]={drawerId:playerId,drawerName:p.name,drawing:valid,automatic};
  r.stageSubmissions.add(playerId);
  const s=p.socketId&&io.sockets.sockets.get(p.socketId);if(s)s.emit('game:submitted',{automatic,message:automatic?'時間切れ！未提出として次へ進みます。':'絵を送信しました。みんなの完成を待っています。'});
  io.to(r.code).emit('game:submissionProgress',{submitted:r.stageSubmissions.size,total:r.playerOrder.length});
  if(r.stageSubmissions.size===r.playerOrder.length){if(r.timer)clearTimeout(r.timer);if(r.stage+1>=r.playerOrder.length-1){r.status='finished';r.finishReason='全員のお絵描きが完了しました。';io.to(r.code).emit('game:results',resultPayload(r));emitRoom(r);}else{r.stage++;sendStage(r);}}
}
function startPrompts(r){
  const ids=[...r.players.keys()];r.playerOrder=ids;r.stage=0;r.chains=[];r.results=[];
  const submissions=[...r.promptSubmissions.entries()];
  if(r.settings.gameMode==='guess'){const [authorId,entry]=submissions[0]||[];const p=r.players.get(authorId);r.chains=[{prompt:entry?.text||'',authorId,authorName:p?.name||'最初の人',drawings:Array(Math.max(1,ids.length-2)).fill(null),guess:null}];r.status='playing';r.stageSubmissions=new Set();r.revealIndex=-1;emitRoom(r);sendGuessStage(r);return;}
  submissions.forEach(([authorId,entry])=>{const p=r.players.get(authorId);r.chains.push({prompt:entry.text,authorId,authorName:p?.name||'参加者',drawings:Array(Math.max(1,ids.length-1)).fill(null)});});
  // Keep original author order stable; every prompt travels through every other player exactly once.
  r.status='playing';emitRoom(r);sendStage(r);
}
function sendGuessStage(r){
  if(r.timer)clearTimeout(r.timer);
  const n=r.playerOrder.length, drawCount=n-2;
  if(r.stage<drawCount){
    const playerId=r.playerOrder[r.stage+1],p=r.players.get(playerId),chain=r.chains[0];
    const s=p?.socketId&&io.sockets.sockets.get(p.socketId);
    if(s)s.emit('game:drawStart',{mode:'guess-draw',prompt:r.stage===0?chain.prompt:null,previousDrawing:r.stage===0?null:chain.drawings[r.stage-1]?.drawing,previousDrawer:r.stage===0?null:chain.drawings[r.stage-1]?.drawerName,stage:r.stage+1,totalStages:drawCount,drawSeconds:r.settings.drawSeconds});
    io.to(r.code).emit('game:stage',{stage:r.stage+1,total:1,deadline:Date.now()+r.settings.drawSeconds*1000});
    r.stageDeadline=Date.now()+r.settings.drawSeconds*1000;
    r.timer=setTimeout(()=>{if(r.status!=='playing')return;const target=r.playerOrder[r.stage+1];const sock=r.players.get(target)?.socketId&&io.sockets.sockets.get(r.players.get(target).socketId);if(sock)sock.emit('game:autoSubmitRequest',{stage:r.stage+1});r.timer=setTimeout(()=>{if(r.status==='playing'&&r.stageSubmissions?.size===0)submitGuessDrawing(r,target,null,true);},2500);},r.settings.drawSeconds*1000);
  }else{
    const guesserId=r.playerOrder[n-1],p=r.players.get(guesserId),chain=r.chains[0],previous=chain.drawings[drawCount-1]?.drawing;
    const s=p?.socketId&&io.sockets.sockets.get(p.socketId);
    if(s)s.emit('game:guessStart',{mode:'guess-answer',previousDrawing:previous,previousDrawer:chain.drawings[drawCount-1]?.drawerName,stage:drawCount+1,totalStages:drawCount,drawSeconds:r.settings.drawSeconds});
    io.to(r.code).emit('game:stage',{stage:drawCount+1,total:1,deadline:Date.now()+r.settings.drawSeconds*1000});
    r.stageDeadline=Date.now()+r.settings.drawSeconds*1000;
    r.timer=setTimeout(()=>{if(r.status!=='playing')return;const sock=p?.socketId&&io.sockets.sockets.get(p.socketId);if(sock)sock.emit('game:autoGuess');r.timer=setTimeout(()=>{if(r.status==='playing'&&!chain.guessSubmitted)finishGuess(r,'');},2500);},r.settings.drawSeconds*1000);
  }
}
function submitGuessDrawing(r,playerId,drawing,automatic=false){
  if(r.status!=='playing'||r.stageSubmissions?.size)return;
  const expected=r.playerOrder[r.stage+1];if(playerId!==expected)return;
  const p=r.players.get(playerId),chain=r.chains[0];if(!p||!chain)return;
  const valid=typeof drawing==='string'&&drawing.startsWith('data:image/png;base64,')&&drawing.length<4_000_000?drawing:null;
  chain.drawings[r.stage]={drawerId:playerId,drawerName:p.name,drawing:valid,automatic};r.stageSubmissions=new Set([playerId]);
  const s=p.socketId&&io.sockets.sockets.get(p.socketId);if(s)s.emit('game:submitted',{automatic,message:'絵を送信しました。'});
  if(r.timer)clearTimeout(r.timer);r.stage++;r.stageSubmissions=new Set();sendGuessStage(r);
}
function finishGuess(r,answer){
  if(r.status!=='playing')return;if(r.timer)clearTimeout(r.timer);
  const guesserId=r.playerOrder[r.playerOrder.length-1],p=r.players.get(guesserId);
  r.chains[0].guess={text:cleanText(answer,160),playerId:guesserId,playerName:p?.name||'最後の人'};r.chains[0].guessSubmitted=true;
  r.status='finished';r.finishReason='お題当てモードが終了しました。';r.revealIndex=-1;
  io.to(r.code).emit('game:results',resultPayload(r));emitRoom(r);
}
function moderatePrompt(text){return /(性的な|裸|殺す|死ね|レイプ|児童ポルノ)/i.test(text);}
app.use(express.json({limit:'1mb'}));
app.use(express.static(path.join(__dirname,'public')));
app.get('/health',(_req,res)=>res.json({ok:true,rooms:rooms.size,uptime:Math.floor(process.uptime()),maintenance:persistent.maintenance}));
app.get('/api/results/:roomCode',(_req,res)=>res.status(404).json({error:'結果データは部屋内でのみ利用できます。'}));
function crc32(buf){let c=0xffffffff;for(let i=0;i<buf.length;i++){c^=buf[i];for(let j=0;j<8;j++)c=(c>>>1)^((c&1)?0xedb88320:0);}return (c^0xffffffff)>>>0;}
function makeZip(files){const locals=[],centrals=[];let offset=0;for(const file of files){const name=Buffer.from(file.name,'utf8'),data=Buffer.isBuffer(file.data)?file.data:Buffer.from(String(file.data));const compressed=zlib.deflateRawSync(data);const crc=crc32(data);const lh=Buffer.alloc(30);lh.writeUInt32LE(0x04034b50,0);lh.writeUInt16LE(20,4);lh.writeUInt16LE(0,6);lh.writeUInt16LE(8,8);lh.writeUInt32LE(crc,14);lh.writeUInt32LE(compressed.length,18);lh.writeUInt32LE(data.length,22);lh.writeUInt16LE(name.length,26);lh.writeUInt16LE(0,28);locals.push(lh,name,compressed);const ch=Buffer.alloc(46);ch.writeUInt32LE(0x02014b50,0);ch.writeUInt16LE(20,4);ch.writeUInt16LE(20,6);ch.writeUInt16LE(0,8);ch.writeUInt16LE(8,10);ch.writeUInt32LE(crc,16);ch.writeUInt32LE(compressed.length,20);ch.writeUInt32LE(data.length,24);ch.writeUInt16LE(name.length,28);ch.writeUInt16LE(0,30);ch.writeUInt16LE(0,32);ch.writeUInt16LE(0,34);ch.writeUInt16LE(0,36);ch.writeUInt32LE(0,38);ch.writeUInt32LE(offset,42);centrals.push(ch,name);offset+=lh.length+name.length+compressed.length;}const central=Buffer.concat(centrals);const end=Buffer.alloc(22);end.writeUInt32LE(0x06054b50,0);end.writeUInt16LE(0,4);end.writeUInt16LE(0,6);end.writeUInt16LE(files.length,8);end.writeUInt16LE(files.length,10);end.writeUInt32LE(central.length,12);end.writeUInt32LE(offset,16);end.writeUInt16LE(0,20);return Buffer.concat([...locals,central,end]);}
app.get('/api/room/:code/results.zip',(req,res)=>{
 const r=rooms.get(String(req.params.code));if(!r||!r.chains)return res.status(404).send('結果がありません');
 const files=[],summary=[];r.chains.forEach((c,i)=>{summary.push({index:i+1,prompt:c.prompt,author:c.authorName,drawings:c.drawings.map((d,j)=>({stage:j+1,drawer:d?.drawerName||'未提出',file:d?.drawing?`chain-${i+1}-step-${j+1}.png`:null})),guess:c.guess||null});c.drawings.forEach((d,j)=>{if(d?.drawing)files.push({name:`chain-${i+1}-step-${j+1}.png`,data:Buffer.from(d.drawing.split(',')[1],'base64')});});});files.push({name:'results.json',data:JSON.stringify(summary,null,2)});const zip=makeZip(files);res.setHeader('Content-Type','application/zip');res.setHeader('Content-Disposition',`attachment; filename="oekaki-${r.code}-results.zip"`);res.send(zip);
});
io.on('connection',socket=>{
 socket.emit('server:info',{version:'1.0.2',maintenance:persistent.maintenance});
 socket.emit('server:stats',{online:io.engine.clientsCount}); io.emit('server:stats',{online:io.engine.clientsCount});
 socket.on('session:resume',({deviceId,profile}={})=>{
  const id=cleanText(deviceId,80);if(!id)return;socket.data.deviceId=id;
  for(const r of rooms.values()){const p=r.players.get(id);if(p){p.socketId=socket.id;p.disconnectedAt=null;socket.data.roomCode=r.code;socket.join(r.code);socket.emit('room:joined',{room:publicRoom(r),isOwner:r.ownerId===id,resumed:true});emitRoom(r);if(r.status==='collecting-prompts')socket.emit('game:promptPhase',{total:r.players.size,submitted:r.promptSubmissions.size,source:r.settings.promptSource,alreadySubmitted:r.promptSubmissions.has(id),mode:r.settings.gameMode,firstPlayerId:r.players.keys().next().value});else if(r.status==='playing'){if(r.settings.gameMode==='guess'){const n=r.playerOrder.length,drawCount=n-2;if(r.stage<drawCount&&r.playerOrder[r.stage+1]===id){const c=r.chains[0];socket.emit('game:drawStart',{mode:'guess-draw',prompt:r.stage===0?c.prompt:null,previousDrawing:r.stage===0?null:c.drawings[r.stage-1]?.drawing,stage:r.stage+1,totalStages:drawCount,drawSeconds:r.settings.drawSeconds});}else if(r.stage>=drawCount&&r.playerOrder[n-1]===id){const c=r.chains[0];socket.emit('game:guessStart',{mode:'guess-answer',previousDrawing:c.drawings[drawCount-1]?.drawing,stage:drawCount+1,totalStages:drawCount,drawSeconds:r.settings.drawSeconds});}}else socket.emit('game:drawStart',taskFor(r,id));socket.emit('game:stage',{stage:r.stage+1,total:r.playerOrder.length,deadline:r.stageDeadline});if(r.stageSubmissions?.has(id))socket.emit('game:submitted',{message:'このステージの絵は送信済みです。'});}else if(r.status==='finished')socket.emit('game:results',resultPayload(r));break;}}
 });
 socket.on('room:create',({name,avatar,color,deviceId,requestedCode,settings}={})=>{
  const id=cleanText(deviceId||socket.data.deviceId,80)||crypto.randomUUID();socket.data.deviceId=id;const playerName=safeName(name);
  if(persistent.maintenance)return socket.emit('notice',{type:'error',message:'現在メンテナンス中です。'});
  if(banned(id,playerName))return socket.emit('notice',{type:'error',message:'この端末またはプレイヤーは利用制限中です。'});
  const code=uniqueCode(requestedCode);if(!code)return socket.emit('notice',{type:'error',message:'その部屋番号は使用中か、形式が正しくありません。'});
  const player={id,name:playerName,avatar:cleanText(avatar,12)||'🐱',color:/^#[0-9a-f]{6}$/i.test(color||'')?color:'#4b8df8',isAdmin:isAdmin(socket),socketId:socket.id};
  const room={code,ownerId:id,ownerName:playerName,players:new Map([[id,player]]),locked:false,status:'lobby',settings:{drawSeconds:Math.max(20,Math.min(600,Number(settings?.drawSeconds)||90)),promptSource:['both','custom','builtin'].includes(settings?.promptSource)?settings.promptSource:'both',gameMode:settings?.gameMode==='guess'?'guess':'normal'},createdAt:Date.now(),promptSubmissions:new Map(),chains:[],stage:-1,kicked:new Set(),kickedNames:new Map()};
  rooms.set(code,room);socket.join(code);socket.data.roomCode=code;socket.emit('room:joined',{room:publicRoom(room),isOwner:true});emitRoom(room);
 });
 socket.on('room:join',({code,name,avatar,color,deviceId}={})=>{
  const id=cleanText(deviceId||socket.data.deviceId,80)||crypto.randomUUID();socket.data.deviceId=id;const r=rooms.get(String(code||'').trim());const playerName=safeName(name);
  if(persistent.maintenance)return socket.emit('notice',{type:'error',message:'現在メンテナンス中です。'});
  if(!r)return socket.emit('notice',{type:'error',message:'部屋が見つかりません。'});
  if(r.kicked?.has(id))return socket.emit('notice',{type:'error',message:'この部屋への再参加は禁止されています。'});
  if(r.locked)return socket.emit('notice',{type:'error',message:'この部屋は参加受付禁止です。'});
  if(r.status!=='lobby')return socket.emit('notice',{type:'error',message:'ゲーム開始後は参加できません。'});
  if(banned(id,playerName))return socket.emit('notice',{type:'error',message:'この端末またはプレイヤーは利用制限中です。'});
  if([...r.players.values()].some(p=>p.name.toLowerCase()===playerName.toLowerCase()))return socket.emit('notice',{type:'error',message:'同じ名前のプレイヤーがいます。'});
  const p={id,name:playerName,avatar:cleanText(avatar,12)||'🐱',color:/^#[0-9a-f]{6}$/i.test(color||'')?color:'#4b8df8',isAdmin:isAdmin(socket),socketId:socket.id};r.players.set(id,p);socket.join(r.code);socket.data.roomCode=r.code;socket.emit('room:joined',{room:publicRoom(r),isOwner:false});emitRoom(r);io.to(r.code).emit('notice',{type:'info',message:`${playerName} が参加しました。`});
 });
 socket.on('room:lock',({locked}={})=>{const r=getRoom(socket);if(!r)return;const id=socket.data.deviceId;const member=r.players.get(id);const admin=!!(member?.isAdmin&&isAdmin(socket));if(r.ownerId!==id&&!admin)return;r.locked=!!locked;emitRoom(r);io.to(r.code).emit('notice',{type:'info',message:r.locked?(admin?'管理者が新規参加を禁止しました。':'部屋主が新規参加を禁止しました。'):(admin?'管理者が参加受付を再開しました。':'部屋主が参加受付を再開しました。')});});
 socket.on('room:changeCode',({code}={})=>{const r=getRoom(socket);if(!r||r.status!=='lobby')return;const id=socket.data.deviceId;const member=r.players.get(id);const admin=!!(member?.isAdmin&&isAdmin(socket));if(r.ownerId!==id&&!admin)return;const next=uniqueCode(code);if(!next)return socket.emit('notice',{type:'error',message:'その部屋番号は使えません。'});const old=r.code;rooms.delete(old);r.code=next;rooms.set(next,r);for(const p of r.players.values()){const s=p.socketId&&io.sockets.sockets.get(p.socketId);if(s){s.leave(old);s.join(next);s.data.roomCode=next;}}emitRoom(r);socket.emit('room:codeChanged',{code:next});});
 socket.on('room:settings',settings=>{const r=getRoom(socket);if(!r||r.status!=='lobby')return;const id=socket.data.deviceId;const member=r.players.get(id);const admin=!!(member?.isAdmin&&isAdmin(socket));if(r.ownerId!==id&&!admin)return;r.settings.drawSeconds=Math.max(20,Math.min(600,Number(settings?.drawSeconds)||90));r.settings.promptSource=['both','custom','builtin'].includes(settings?.promptSource)?settings.promptSource:'both';if(['normal','guess'].includes(settings?.gameMode))r.settings.gameMode=settings.gameMode;emitRoom(r);});
 socket.on('game:start',()=>{const r=getRoom(socket);const member=r?.players.get(socket.data.deviceId);const allowed=!!r&&(r.ownerId===socket.data.deviceId||(member?.isAdmin&&isAdmin(socket)));if(!r||!allowed||r.status!=='lobby')return;if(r.players.size<MIN_PLAYERS)return socket.emit('notice',{type:'error',message:`ゲーム開始には${MIN_PLAYERS}人以上必要です。現在${r.players.size}人です。`});r.status='collecting-prompts';r.promptSubmissions=new Map();r.chains=[];io.to(r.code).emit('game:promptPhase',{total:r.players.size,source:r.settings.promptSource,builtinPrompts:BUILTIN_PROMPTS,mode:r.settings.gameMode,firstPlayerId:r.players.keys().next().value});emitRoom(r);});
 socket.on('prompt:submit',({prompt,source}={})=>{const r=getRoom(socket);if(!r||r.status!=='collecting-prompts')return;const id=socket.data.deviceId;if(!r.players.has(id)||r.promptSubmissions.has(id))return;if(r.settings.gameMode==='guess'&&id!==[...r.players.keys()][0])return socket.emit('notice',{type:'error',message:'最初の人がお題を決めるのを待ってね。'});let text='';if(source==='builtin'&&r.settings.promptSource!=='custom'){text=cleanText(prompt,80);if(!BUILTIN_PROMPTS.includes(text))return socket.emit('notice',{type:'error',message:'一覧から用意されたお題を選んでください。'});}else{text=cleanText(prompt,80);if(text.length<2)return socket.emit('notice',{type:'error',message:'お題を2文字以上入力してください。'});if(r.settings.promptSource==='builtin')return socket.emit('notice',{type:'error',message:'この部屋では用意されたお題から選んでください。'});}
  if(moderatePrompt(text))return socket.emit('notice',{type:'error',message:'このお題は投稿できません。別のお題にしてね。'});
  const p=r.players.get(id);r.promptSubmissions.set(id,{text,source:source==='builtin'?'builtin':'custom'});
  const review={id:crypto.randomUUID(),roomCode:r.code,playerId:id,playerName:p.name,text,at:new Date().toISOString(),status:'pending'};persistent.prompts.unshift(review);persistent.prompts=persistent.prompts.slice(0,1000);savePersistent();
  socket.emit('prompt:accepted',{text});io.to(r.code).emit('game:promptProgress',{submitted:r.promptSubmissions.size,total:r.settings.gameMode==='guess'?1:r.players.size});if(r.settings.gameMode==='guess'||r.promptSubmissions.size===r.players.size)startPrompts(r);
 });
 socket.on('game:submit',({drawing,automatic}={})=>{const r=getRoom(socket);if(!r||r.status!=='playing')return;if(r.settings.gameMode==='guess')return submitGuessDrawing(r,socket.data.deviceId,drawing,!!automatic);submitDrawing(r,socket.data.deviceId,drawing,!!automatic);});
 socket.on('game:guessSubmit',({answer}={})=>{const r=getRoom(socket);if(!r||r.status!=='playing'||r.settings.gameMode!=='guess')return;if(socket.data.deviceId!==r.playerOrder[r.playerOrder.length-1])return;finishGuess(r,answer);});
 socket.on('game:stamp',({stamp}={})=>{const r=getRoom(socket);if(!r||r.status!=='playing')return;const p=r.players.get(socket.data.deviceId);if(!p)return;const allowed=['😂','😭','👍','🤔','💀','✨'];if(!allowed.includes(stamp))return;io.to(r.code).emit('game:stamp',{name:p.name,stamp});});
 socket.on('game:reportPrompt',({reason}={})=>{const r=getRoom(socket);if(!r||r.status!=='playing')return;const task=taskFor(r,socket.data.deviceId);if(!task)return;const prompt=r.chains[task.promptIndex];const report={id:crypto.randomUUID(),type:'prompt',roomCode:r.code,playerName:r.players.get(socket.data.deviceId)?.name||'',prompt:prompt.prompt,reason:cleanText(reason,120)||'不適切なお題',at:new Date().toISOString(),status:'pending'};persistent.reports.unshift(report);savePersistent();socket.emit('notice',{type:'success',message:'お題を報告しました。'});});
 socket.on('room:kick',({playerId,reason}={})=>{
    const r=getRoom(socket);if(!r)return;
    const requesterId=socket.data.deviceId;
    const requester=r.players.get(requesterId);
    const admin=!!(requester?.isAdmin&&isAdmin(socket));
    if(!admin&&r.ownerId!==requesterId)return;
    const target=r.players.get(playerId);if(!target||playerId===requesterId)return;
    if(!admin&&target.isAdmin)return socket.emit('notice',{type:'error',message:'管理者を部屋主がキックすることはできません。'});
    const why=cleanText(reason,120)||(admin?'管理者によるキック':'部屋主によるキック');
    if(r.status==='playing')forceEnd(r,admin?'管理者によるキックが行われたため、このゲームは終了しました。':'部屋主によるキックが行われたため、このゲームは終了しました。');
    if(admin&&r.ownerId===playerId){
      r.kicked.add(playerId);r.kickedNames.set(playerId,target.name);
      destroyRoom(r,'部屋主が管理者によってキックされたため、部屋は解散しました。');
      socket.emit('notice',{type:'success',message:`${target.name} をキックし、部屋を解散しました。`});
      return;
    }
    r.kicked.add(playerId);r.kickedNames.set(playerId,target.name);
    removePlayerFromRoom(r,playerId,why,false);
    io.to(r.code).emit('notice',{type:'info',message:`${target.name} が${admin?'管理者':'部屋主'}によってキックされました。`});
  });
 socket.on('room:unkick',({playerId}={})=>{const r=getRoom(socket);if(!r||r.ownerId!==socket.data.deviceId)return;r.kicked.delete(playerId);r.kickedNames.delete(playerId);emitRoom(r);socket.emit('notice',{type:'success',message:'この部屋への再参加制限を解除しました。'});});
 socket.on('game:finishEarly',()=>{const r=getRoom(socket);if(!r||r.status!=='playing')return;const id=socket.data.deviceId;const member=r.players.get(id);const admin=!!(member?.isAdmin&&isAdmin(socket));if(r.ownerId!==id&&!admin)return;if(admin){forceEnd(r,'管理者がゲームを途中終了しました。');return;}if(r.pendingAdminAction?.action==='finish')return;if(!requestAdminApproval(r,'finish',id))forceEnd(r,'部屋主がゲームを途中終了しました（管理者不在のため確認なし）。');});
 socket.on('game:revealNext',()=>{const r=getRoom(socket);if(!r||r.status!=='finished')return;const id=socket.data.deviceId;const member=r.players.get(id);const admin=!!(member?.isAdmin&&isAdmin(socket));if(r.ownerId!==id&&!admin)return;if(admin){advanceReveal(r);return;}if(r.pendingAdminAction?.action==='reveal')return;if(!requestAdminApproval(r,'reveal',id))advanceReveal(r);});
 socket.on('room:dissolve',()=>{const r=getRoom(socket);if(!r)return;const id=socket.data.deviceId;const member=r.players.get(id);const admin=!!(member?.isAdmin&&isAdmin(socket));if(r.ownerId!==id&&!admin)return;if(!admin&&requestAdminApproval(r,'dissolve',id))return;destroyRoom(r,admin?'管理者が部屋を解散しました。':'部屋主が解散しました。');});
 socket.on('room:replay',()=>{const r=getRoom(socket);if(!r||r.status!=='finished')return;const id=socket.data.deviceId;const member=r.players.get(id);const admin=!!(member?.isAdmin&&isAdmin(socket));if(r.ownerId!==id&&!admin)return;if(r.players.size<MIN_PLAYERS)return socket.emit('notice',{type:'error',message:`再試合には${MIN_PLAYERS}人以上必要です。現在${r.players.size}人です。`});if(!admin&&requestAdminApproval(r,'replay',id))return;resetForReplay(r);});
 socket.on('room:adminDecision',({requestId,approve}={})=>{const r=getRoom(socket);if(!r||!adminOnly(socket))return;const pending=r.pendingAdminAction;if(!pending||pending.id!==requestId||!pending.adminIds.includes(socket.data.deviceId))return;if(pending.timer)clearTimeout(pending.timer);r.pendingAdminAction=null;if(!approve){io.to(r.code).emit('room:adminActionCancelled',{message:'管理者が操作を拒否しました。'});return;}if(pending.action==='replay'&&r.status==='finished'){if(r.players.size<MIN_PLAYERS){io.to(r.code).emit('room:adminActionCancelled',{message:`再試合には${MIN_PLAYERS}人以上必要です。`});return;}resetForReplay(r);}else if(pending.action==='dissolve')destroyRoom(r,'管理者が部屋主の解散を承認しました。');else if(pending.action==='reveal'&&r.status==='finished'){advanceReveal(r);}else if(pending.action==='finish'&&r.status==='playing'){forceEnd(r,'部屋主がゲームを途中終了しました（管理者承認済み）。');}});
 socket.on('report:bug',({message,contact}={})=>{const bug={id:crypto.randomUUID(),message:cleanText(message,1000),contact:cleanText(contact,100),at:new Date().toISOString(),status:'pending'};if(!bug.message)return socket.emit('notice',{type:'error',message:'不具合の内容を入力してください。'});persistent.bugs.unshift(bug);savePersistent();socket.emit('notice',{type:'success',message:'不具合報告を送信しました。'});});
 socket.on('admin:login',({password}={})=>{const ip=socket.handshake.address||'unknown';const a=loginAttempts.get(ip)||{count:0,until:0};if(a.until>Date.now())return socket.emit('admin:loginResult',{ok:false,message:'入力制限中です。時間をおいて再試行してください。'});const supplied=crypto.createHash('sha256').update(String(password??'')).digest();const expected=crypto.createHash('sha256').update(ADMIN_PASSWORD).digest();if(!ADMIN_PASSWORD||typeof password!=='string'||!crypto.timingSafeEqual(supplied,expected)){a.count++;if(a.count>=5){a.count=0;a.until=Date.now()+5*60*1000;}loginAttempts.set(ip,a);return socket.emit('admin:loginResult',{ok:false,message:'パスワードが違います。'});}loginAttempts.delete(ip);const token=crypto.randomBytes(32).toString('hex');adminSessions.set(token,{expires:Date.now()+30*60*1000});socket.data.adminToken=token;const activeRoom=getRoom(socket);const activePlayer=activeRoom?.players.get(socket.data.deviceId);if(activePlayer)activePlayer.isAdmin=true;if(activeRoom)emitRoom(activeRoom);socket.emit('admin:loginResult',{ok:true});logAdmin('login',{socketId:socket.id});});
 socket.on('admin:dashboard',()=>{if(!adminOnly(socket))return;socket.emit('admin:dashboardData',{rooms:[...rooms.values()].map(r=>({...publicRoom(r),players:[...r.players.values()].map(p=>({id:p.id,name:p.name,avatar:p.avatar,deviceId:p.id}))})),bans:persistent.bans,prompts:persistent.prompts.slice(0,300),reports:persistent.reports.slice(0,300),bugs:persistent.bugs.slice(0,200),logs:persistent.logs.slice(0,300),server:{uptime:process.uptime(),sockets:io.engine.clientsCount,maintenance:persistent.maintenance}});});
 socket.on('admin:kick',({roomCode,playerId,reason}={})=>{if(!adminOnly(socket))return;const r=rooms.get(String(roomCode));if(!r||!r.players.has(playerId))return;const p=r.players.get(playerId);r.kicked.add(playerId);r.kickedNames.set(playerId,p.name);if(r.status==='playing')forceEnd(r,'管理者による処分が行われたため、このゲームは終了しました。');logAdmin('kick',{roomCode:r.code,playerName:p.name,reason:cleanText(reason,120)});if(r.ownerId===playerId){destroyRoom(r,'部屋主が管理者によってキックされたため、部屋は解散しました。');}else{removePlayerFromRoom(r,playerId,cleanText(reason,120)||'管理者によるキック',false);}socket.emit('admin:actionResult',{message:`${p.name} をキックしました。`});});
 socket.on('admin:timeout',({playerId,playerName,minutes,reason}={})=>{if(!adminOnly(socket))return;const name=safeName(playerName);const duration=Math.max(1,Math.min(525600,Number(minutes)||1));const until=Date.now()+duration*60000;const ban={id:crypto.randomUUID(),deviceId:playerId||null,name,nameKey:name.toLowerCase(),permanent:false,until,reason:cleanText(reason,120)};persistent.bans=persistent.bans.filter(b=>!(playerId&&b.deviceId===playerId)&&b.nameKey!==ban.nameKey);persistent.bans.push(ban);savePersistent();for(const r of rooms.values())for(const p of [...r.players.values()])if((playerId&&p.id===playerId)||p.name.toLowerCase()===ban.nameKey){if(r.status==='playing')forceEnd(r,'参加者へのタイムアウトによりゲームが終了しました。');if(r.ownerId===p.id)destroyRoom(r,'部屋主がタイムアウトされたため、部屋は解散しました。');else removePlayerFromRoom(r,p.id,ban.reason||'タイムアウト',false);}logAdmin('timeout',{name,minutes:duration,reason:ban.reason});socket.emit('admin:actionResult',{message:`${name} を ${duration} 分間タイムアウトしました。`});});
 socket.on('admin:ban',({playerId,playerName,reason}={})=>{if(!adminOnly(socket))return;const name=safeName(playerName);const ban={id:crypto.randomUUID(),deviceId:playerId||null,name,nameKey:name.toLowerCase(),permanent:true,until:null,reason:cleanText(reason,120)};persistent.bans=persistent.bans.filter(b=>!(playerId&&b.deviceId===playerId)&&b.nameKey!==ban.nameKey);persistent.bans.push(ban);savePersistent();for(const r of rooms.values())for(const p of [...r.players.values()])if((playerId&&p.id===playerId)||p.name.toLowerCase()===ban.nameKey){if(r.status==='playing')forceEnd(r,'参加者への永久BANによりゲームが終了しました。');if(r.ownerId===p.id)destroyRoom(r,'部屋主が永久BANされたため、部屋は解散しました。');else removePlayerFromRoom(r,p.id,ban.reason||'永久BAN',false);}logAdmin('permanent-ban',{name,reason:ban.reason});socket.emit('admin:actionResult',{message:`${name} を永久BANしました。`});});
 socket.on('admin:unban',({banId}={})=>{if(!adminOnly(socket))return;const b=persistent.bans.find(x=>x.id===banId);persistent.bans=persistent.bans.filter(x=>x.id!==banId);savePersistent();logAdmin('unban',{name:b?.name||'',banId});socket.emit('admin:actionResult',{message:'利用制限を解除しました。'});});
 socket.on('admin:dissolve',({roomCode}={})=>{if(!adminOnly(socket))return;const r=rooms.get(String(roomCode));if(r){logAdmin('dissolve-room',{roomCode:r.code});destroyRoom(r,'管理者によって部屋が解散されました。');socket.emit('admin:actionResult',{message:`部屋 ${roomCode} を解散しました。`});}});
 socket.on('admin:promptAction',({promptId,action}={})=>{if(!adminOnly(socket))return;const p=persistent.prompts.find(x=>x.id===promptId);if(!p)return;p.status=action==='delete'?'deleted':'reviewed';if(action==='delete'){for(const room of rooms.values()){if(room.status==='collecting-prompts'){for(const [pid,entry] of room.promptSubmissions)if(entry.text===p.text)room.promptSubmissions.delete(pid);io.to(room.code).emit('game:promptProgress',{submitted:room.promptSubmissions.size,total:room.players.size});}else if(room.status==='playing'&&room.chains.some(c=>c.prompt===p.text))forceEnd(room,'管理者がお題を削除したため、このゲームは終了しました。');}}logAdmin('prompt-'+p.status,{promptId,text:p.text});savePersistent();socket.emit('admin:actionResult',{message:action==='delete'?'お題を削除扱いにしました。':'お題を確認済みにしました。'});});
 socket.on('admin:reportAction',({reportId,action}={})=>{if(!adminOnly(socket))return;const r=persistent.reports.find(x=>x.id===reportId);if(r)r.status=action==='close'?'closed':'reviewed';const b=persistent.bugs.find(x=>x.id===reportId);if(b)b.status='reviewed';savePersistent();socket.emit('admin:actionResult',{message:'確認状態を更新しました。'});});
 socket.on('admin:maintenance',({enabled}={})=>{if(!adminOnly(socket))return;persistent.maintenance=!!enabled;savePersistent();io.emit('server:info',{version:'1.0.2',maintenance:persistent.maintenance});logAdmin('maintenance',{enabled:persistent.maintenance});socket.emit('admin:actionResult',{message:persistent.maintenance?'メンテナンスを開始しました。':'メンテナンスを解除しました。'});});
 socket.on('admin:changePassword',({newPassword}={})=>{if(!adminOnly(socket))return;const next=String(newPassword||'');if(next.length<12||next.length>200||/[\r\n]/.test(next))return socket.emit('notice',{type:'error',message:'新しいパスワードは12文字以上200文字以内にしてください。'});const envPath=path.join(__dirname,'.env');let lines='';try{lines=fs.existsSync(envPath)?fs.readFileSync(envPath,'utf8'):'';}catch{}const line=`ADMIN_PASSWORD=${JSON.stringify(next)}`;if(/^ADMIN_PASSWORD=.*/m.test(lines))lines=lines.replace(/^ADMIN_PASSWORD=.*/m,line);else lines=(lines.trim()?lines.trim()+'\n':'')+line+'\n';fs.writeFileSync(envPath,lines,{mode:0o600});ADMIN_PASSWORD=next;process.env.ADMIN_PASSWORD=next;for(const token of adminSessions.keys())if(token!==socket.data.adminToken)adminSessions.delete(token);logAdmin('change-admin-password',{socketId:socket.id});socket.emit('notice',{type:'success',message:'管理者パスワードを変更しました。次回から新しいパスワードを使ってください。'});});
 socket.on('admin:logout',()=>{if(socket.data.adminToken)adminSessions.delete(socket.data.adminToken);socket.data.adminToken=null;socket.emit('admin:loggedOut');});
 socket.on('disconnect',()=>{io.emit('server:stats',{online:io.engine.clientsCount});const r=getRoom(socket);if(!r)return;const id=socket.data.deviceId;const p=r.players.get(id);if(!p||p.socketId!==socket.id)return;p.socketId=null;p.disconnectedAt=Date.now();const code=r.code;const wait=r.ownerId===id?30000:60000;setTimeout(()=>{const current=rooms.get(code);const player=current?.players.get(id);if(!current||!player||player.socketId||!player.disconnectedAt)return;if(current.ownerId===id){destroyRoom(current,'部屋主が切断されたため部屋を解散しました。');}else{if(current.status==='playing')forceEnd(current,'参加者の接続が切れたためゲームを終了しました。');current.players.delete(id);emitRoom(current);}},wait);});
});
initPersistent().then(()=>{server.listen(PORT, '0.0.0.0', ()=>{if(!ADMIN_PASSWORD)console.warn('警告: ADMIN_PASSWORD が未設定です。.env を確認してください。');console.log(`お絵かき伝言ゲーム: http://localhost:${PORT}`);});}).catch(e=>{console.error('管理データの初期化に失敗したためサーバーを起動しません:',e);process.exitCode=1;});
