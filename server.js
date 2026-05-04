/**
 * GeoDuel Server v2
 * Rules:
 *  - Team score = best individual score in the team (per round)
 *  - BR tie at last place = nobody loses a life that round
 *  - Locations = world only
 */
const { WebSocketServer, WebSocket } = require('ws');
const PORT = process.env.PORT || 8080;
const MAX_SCORE = 5000;

const WORLD_LOCS = [
  {lat:48.8566,lng:2.3522},{lat:35.6762,lng:139.6503},{lat:-33.8688,lng:151.2093},
  {lat:40.7128,lng:-74.006},{lat:-23.5505,lng:-46.6333},{lat:55.7558,lng:37.6173},
  {lat:1.3521,lng:103.8198},{lat:19.076,lng:72.8777},{lat:30.0444,lng:31.2357},
  {lat:-1.2921,lng:36.8219},{lat:51.5074,lng:-0.1278},{lat:52.52,lng:13.405},
  {lat:37.5665,lng:126.978},{lat:25.2048,lng:55.2708},{lat:-34.6037,lng:-58.3816},
  {lat:59.9139,lng:10.7522},{lat:60.1699,lng:24.9384},{lat:39.9042,lng:116.4074},
  {lat:22.3193,lng:114.1694},{lat:13.7563,lng:100.5018},{lat:41.9028,lng:12.4964},
  {lat:37.9838,lng:23.7275},{lat:6.5244,lng:3.3792},{lat:-4.4419,lng:15.2663},
  {lat:14.6928,lng:-17.4467},{lat:33.5731,lng:-7.5898},{lat:-26.2041,lng:28.0473},
  {lat:9.0579,lng:7.4951},{lat:43.7102,lng:7.262},{lat:50.0755,lng:14.4378},
  {lat:47.4979,lng:19.0402},{lat:52.2297,lng:21.0122},{lat:59.437,lng:24.7536},
  {lat:47.3769,lng:8.5417},{lat:45.4654,lng:9.1859},{lat:41.0082,lng:28.9784},
  {lat:3.1412,lng:101.6865},{lat:10.8231,lng:106.6297},{lat:21.0285,lng:105.8542},
  {lat:28.6139,lng:77.209},{lat:12.9716,lng:77.5946},{lat:23.8103,lng:90.4125},
  {lat:19.4326,lng:-99.1332},{lat:4.711,lng:-74.0721},{lat:-12.0464,lng:-77.0428},
  {lat:-0.1807,lng:-78.4678},{lat:23.1136,lng:-82.3666},{lat:17.9953,lng:-76.7931},
  {lat:45.4215,lng:-75.6972},{lat:43.6532,lng:-79.3832},{lat:49.2827,lng:-123.1207},
  {lat:36.7372,lng:3.0865},{lat:15.5527,lng:32.5324},{lat:-18.9137,lng:47.5361},
  {lat:33.5138,lng:36.2765},{lat:35.6892,lng:51.389},{lat:24.8607,lng:67.0011},
];

function haversine(lat1,lng1,lat2,lng2){
  const R=6371,r=d=>d*Math.PI/180;
  const a=Math.sin(r(lat2-lat1)/2)**2+Math.cos(r(lat1))*Math.cos(r(lat2))*Math.sin(r(lng2-lng1)/2)**2;
  return R*2*Math.atan2(Math.sqrt(a),Math.sqrt(1-a));
}
function calcScore(d){ return d<0.05 ? MAX_SCORE : Math.max(0,Math.round(MAX_SCORE*Math.exp(-d/2000))); }
function randId(){ return Math.random().toString(36).substring(2,8).toUpperCase(); }
function shuffle(a){ return [...a].sort(()=>Math.random()-.5); }
function getLocs(n){ return shuffle(WORLD_LOCS).slice(0,Math.min(n,WORLD_LOCS.length)); }

const DEFAULT_RULES = { rounds:5, timePerRound:60, gameMode:'solo', brLives:3 };

const rooms = new Map();

function broadcast(room, msg, filterFn=null){
  const d = JSON.stringify(msg);
  room.players.forEach(p => {
    if(filterFn && !filterFn(p)) return;
    if(p.ws.readyState === WebSocket.OPEN) p.ws.send(d);
  });
}
function send(ws, msg){ if(ws.readyState===WebSocket.OPEN) ws.send(JSON.stringify(msg)); }

function roomPublic(room){
  return {
    roomId: room.id, hostId: room.hostId, state: room.state,
    round: room.currentRound, totalRounds: room.rules.rounds,
    rules: room.rules, teams: room.teams,
    players: room.players.map(p=>({
      id:p.id, name:p.name, score:p.score,
      team:p.team, lives:p.lives, eliminated:p.eliminated
    })),
  };
}

function assignTeams(room){
  const {gameMode} = room.rules;
  const isTeamMode = ['duel','teams2v2','teams'].includes(gameMode);
  if(isTeamMode){
    const shuffled = shuffle(room.players);
    const half = Math.ceil(shuffled.length/2);
    shuffled.forEach((p,i) => { p.team = i < half ? 'A' : 'B'; });
    room.teams = { A:{name:'Team A',score:0}, B:{name:'Team B',score:0} };
  } else {
    room.players.forEach(p => { p.team = null; });
    room.teams = null;
  }
}

function startRound(room){
  room.state = 'playing';
  room.roundGuesses = {};
  room.roundStartTime = Date.now();
  const loc = room.locations[room.currentRound-1];
  const tl = room.rules.timePerRound;
  const active = room.players.filter(p=>!p.eliminated);
  broadcast(room, {
    type:'round_start', round:room.currentRound, totalRounds:room.rules.rounds,
    location:loc, timeLimit:tl,
    activePlayers: active.map(p=>({id:p.id,name:p.name,team:p.team,lives:p.lives})),
  });
  if(tl>0) room.roundTimer = setTimeout(()=>endRound(room),(tl+2)*1000);
}

function endRound(room){
  if(room.roundTimer){ clearTimeout(room.roundTimer); room.roundTimer=null; }
  room.state = 'round_end';
  const loc = room.locations[room.currentRound-1];
  const {gameMode} = room.rules;
  const active = room.players.filter(p=>!p.eliminated);

  // Individual results
  const results = active.map(p => {
    const g = room.roundGuesses[p.id];
    let distance=null, roundScore=0;
    if(g){ distance=haversine(loc.lat,loc.lng,g.lat,g.lng); roundScore=calcScore(distance); }
    p.score += roundScore;
    return { playerId:p.id, playerName:p.name, team:p.team, guess:g||null,
      distance: distance!==null ? Math.round(distance) : null,
      roundScore, totalScore:p.score };
  });

  // Team score = BEST individual score in team this round
  if(room.teams){
    Object.keys(room.teams).forEach(t => {
      const teamRound = results.filter(r=>r.team===t);
      const best = teamRound.length ? Math.max(...teamRound.map(r=>r.roundScore)) : 0;
      room.teams[t].score += best;
    });
  }

  // Battle Royale elimination logic
  // Rule: tie at last place = nobody loses a life
  let eliminated = [];
  if(gameMode==='battle_royale' && active.length>1){
    // Players who didn't guess at all always lose a life
    const noGuess = results.filter(r=>r.distance===null);
    noGuess.forEach(r=>{
      const p=room.players.find(x=>x.id===r.playerId);
      if(p){ p.lives--; if(p.lives<=0){ p.eliminated=true; eliminated.push(p.id); } }
    });

    // Among players who guessed: find the max distance
    const withGuess = results.filter(r=>r.distance!==null);
    if(withGuess.length>1){
      const maxDist = Math.max(...withGuess.map(r=>r.distance));
      const losers = withGuess.filter(r=>r.distance===maxDist);
      // Only 1 loser (no tie) → they lose a life
      if(losers.length===1){
        const p = room.players.find(x=>x.id===losers[0].playerId);
        if(p && !p.eliminated){
          p.lives--;
          if(p.lives<=0){ p.eliminated=true; eliminated.push(p.id); }
        }
      }
      // Tie → nobody loses a life (per rule)
    }
  }

  broadcast(room, {
    type:'round_end', round:room.currentRound, correctLocation:loc,
    results, teams:room.teams, eliminated,
    players: room.players.map(p=>({
      id:p.id,name:p.name,score:p.score,team:p.team,lives:p.lives,eliminated:p.eliminated
    })),
  });

  // BR: auto-end if 1 or fewer alive
  if(gameMode==='battle_royale'){
    const alive = room.players.filter(p=>!p.eliminated);
    if(alive.length<=1){ setTimeout(()=>endGame(room),3500); return; }
  }
}

function nextRound(room){
  room.currentRound++;
  if(room.currentRound > room.rules.rounds) endGame(room);
  else startRound(room);
}

function endGame(room){
  room.state = 'game_end';
  const {gameMode} = room.rules;
  let leaderboard;

  if(room.teams){
    leaderboard = Object.entries(room.teams).map(([id,t])=>({
      teamId:id, teamName:t.name, score:t.score,
      players: room.players.filter(p=>p.team===id).map(p=>({id:p.id,name:p.name,score:p.score})),
    })).sort((a,b)=>b.score-a.score).map((t,i)=>({...t,rank:i+1}));
  } else if(gameMode==='battle_royale'){
    const alive = room.players.filter(p=>!p.eliminated).sort((a,b)=>b.score-a.score);
    const dead  = room.players.filter(p=>p.eliminated).sort((a,b)=>b.score-a.score);
    leaderboard = [...alive,...dead].map((p,i)=>({
      rank:i+1, id:p.id, name:p.name, score:p.score,
      eliminated:p.eliminated, lives:p.lives,
    }));
  } else {
    leaderboard = [...room.players].sort((a,b)=>b.score-a.score)
      .map((p,i)=>({rank:i+1,id:p.id,name:p.name,score:p.score}));
  }

  broadcast(room, { type:'game_end', leaderboard, isTeamMode:!!room.teams, gameMode });
}

// ─── WebSocket server ─────────────────────────────────────────────────────────
const wss = new WebSocketServer({ port: PORT });
console.log(`🌍 GeoDuel v2 running on ws://0.0.0.0:${PORT}`);

wss.on('connection', ws => {
  let playerId=null, roomId=null;

  ws.on('message', raw => {
    let msg; try{ msg=JSON.parse(raw); }catch{ return; }
    const {type} = msg;

    if(type==='create_room'){
      roomId=randId(); playerId=randId();
      const rules = {...DEFAULT_RULES, ...msg.rules};
      const room = {
        id:roomId, hostId:playerId, state:'lobby', currentRound:0, rules,
        locations:[], roundGuesses:{}, roundTimer:null, teams:null,
        players:[{id:playerId,name:msg.playerName,score:0,team:null,lives:rules.brLives,eliminated:false,ws}],
      };
      rooms.set(roomId,room);
      send(ws,{type:'room_created',playerId,...roomPublic(room)});
    }

    else if(type==='join_room'){
      const room = rooms.get(msg.roomId?.toUpperCase());
      if(!room){ send(ws,{type:'error',message:'Room introuvable.'}); return; }
      if(room.state!=='lobby'){ send(ws,{type:'error',message:'Partie en cours.'}); return; }
      if(room.players.length>=8){ send(ws,{type:'error',message:'Room pleine (max 8).'}); return; }
      playerId=randId(); roomId=msg.roomId.toUpperCase();
      room.players.push({id:playerId,name:msg.playerName,score:0,team:null,lives:room.rules.brLives,eliminated:false,ws});
      send(ws,{type:'room_joined',playerId,...roomPublic(room)});
      broadcast(room,{type:'player_joined',...roomPublic(room)});
    }

    else if(type==='update_rules'){
      const room=rooms.get(roomId);
      if(!room||room.hostId!==playerId||room.state!=='lobby') return;
      room.rules={...room.rules,...msg.rules};
      room.players.forEach(p=>{ p.lives=room.rules.brLives; });
      broadcast(room,{type:'rules_updated',...roomPublic(room)});
    }

    else if(type==='start_game'){
      const room=rooms.get(roomId);
      if(!room||room.hostId!==playerId||room.state!=='lobby') return;
      room.currentRound=1;
      room.locations=getLocs(room.rules.rounds);
      room.players.forEach(p=>{ p.score=0; p.eliminated=false; p.lives=room.rules.brLives; });
      assignTeams(room);
      broadcast(room,{type:'game_starting',rules:room.rules,teams:room.teams});
      setTimeout(()=>startRound(room),1500);
    }

    else if(type==='submit_guess'){
      const room=rooms.get(roomId);
      if(!room||room.state!=='playing') return;
      const player=room.players.find(p=>p.id===playerId);
      if(!player||player.eliminated) return;
      if(room.roundGuesses[playerId]) return; // already guessed
      room.roundGuesses[playerId]={lat:msg.lat,lng:msg.lng};
      const active=room.players.filter(p=>!p.eliminated);
      broadcast(room,{
        type:'player_guessed', playerId, playerName:player.name,
        guessCount:Object.keys(room.roundGuesses).length,
        activePlayers:active.length,
      });
      if(Object.keys(room.roundGuesses).length>=active.length) endRound(room);
    }

    else if(type==='next_round'){
      const room=rooms.get(roomId);
      if(!room||room.hostId!==playerId||room.state!=='round_end') return;
      nextRound(room);
    }

    else if(type==='play_again'){
      const room=rooms.get(roomId);
      if(!room||room.hostId!==playerId) return;
      room.state='lobby'; room.currentRound=0; room.teams=null;
      room.players.forEach(p=>{ p.score=0; p.eliminated=false; p.lives=room.rules.brLives; });
      broadcast(room,{type:'back_to_lobby',...roomPublic(room)});
    }

    else if(type==='ping') send(ws,{type:'pong'});
  });

  ws.on('close', ()=>{
    if(!roomId||!playerId) return;
    const room=rooms.get(roomId);
    if(!room) return;
    room.players=room.players.filter(p=>p.id!==playerId);
    if(room.players.length===0){ if(room.roundTimer)clearTimeout(room.roundTimer); rooms.delete(roomId); return; }
    if(room.hostId===playerId) room.hostId=room.players[0].id;
    broadcast(room,{type:'player_left',...roomPublic(room)});
    if(room.state==='playing'){
      const active=room.players.filter(p=>!p.eliminated);
      if(active.length>0 && active.every(p=>room.roundGuesses[p.id])) endRound(room);
    }
  });

  ws.on('error', e=>console.error('WS error:',e.message));
});
