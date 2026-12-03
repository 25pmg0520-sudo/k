/* PeerJS 기반 방 연결: 방마다 먼저 들어온 기기가 중계(hub)를 맡고, 중계가 나가면 남은 기기 중 하나가 이어받는다 */
(function(){
const NS="geupsikpan-v1-";
const q=new URLSearchParams(location.search).get("ps");
const OPT=q?{host:q.split(":")[0],port:+(q.split(":")[1]||9000),path:"/",secure:false}:{};
const rid=()=>Math.random().toString(36).slice(2,10);
function room(name){
  const mid=rid();let pres={},list=[],cbs=[],errs=[],peer=null,hubConn=null,isHub=false,conns=new Set(),table=new Map(),closed=false,timer=null;
  const emit=()=>{const peers=list.map(x=>({peer:x.mid,isMe:x.mid===mid,sameTab:x.mid===mid,presence:x.pres||{}}));cbs.forEach(f=>{try{f({peers})}catch(e){console.error(e)}})};
  const hubList=()=>{table.set(mid,{pres,conn:null});list=[...table].map(([m,v])=>({mid:m,pres:v.pres}));const msg={t:"list",list};conns.forEach(c=>{try{c.open&&c.send(msg)}catch(e){}});emit()};
  const retry=()=>{if(closed)return;clearTimeout(timer);timer=setTimeout(start,300+Math.random()*900)};
  function start(){
    if(closed)return;try{peer&&peer.destroy()}catch(e){}
    isHub=false;hubConn=null;conns.clear();table.clear();
    const p=new Peer(NS+name,OPT);peer=p;
    p.on("open",()=>{isHub=true;hubList()});
    p.on("connection",c=>{conns.add(c);
      c.on("data",d=>{if(d&&d.t==="p"){c._mid=d.mid;table.set(d.mid,{pres:d.pres,conn:c});hubList()}});
      const gone=()=>{conns.delete(c);if(c._mid&&table.get(c._mid)&&table.get(c._mid).conn===c){table.delete(c._mid);hubList()}};
      c.on("close",gone);c.on("error",gone)});
    p.on("disconnected",()=>{if(!closed&&isHub)try{p.reconnect()}catch(e){}});
    p.on("error",e=>{
      if(p!==peer)return;
      if(e.type==="unavailable-id"){try{p.destroy()}catch(_){}client()}
      else if(["network","server-error","socket-error","socket-closed","browser-incompatible"].includes(e.type)){errs.forEach(f=>f(e));retry()}
    })}
  function client(){
    if(closed)return;const p=new Peer(OPT);peer=p;
    p.on("open",()=>{const c=p.connect(NS+name,{reliable:true});hubConn=c;
      const t=setTimeout(()=>{if(!c.open){retry()}},6000);
      c.on("open",()=>{clearTimeout(t);c.send({t:"p",mid,pres})});
      c.on("data",d=>{if(d&&d.t==="list"){list=d.list;emit()}});
      c.on("close",()=>{if(peer===p)retry()});});
    p.on("error",e=>{if(p!==peer)return;retry()});
  }
  start();
  return{
    presence(o){pres=Object.assign({},pres,o);Object.keys(pres).forEach(k=>pres[k]===null&&delete pres[k]);
      if(isHub)hubList();else if(hubConn&&hubConn.open)try{hubConn.send({t:"p",mid,pres})}catch(e){}
      return Promise.resolve()},
    onPeers(f,err){cbs.push(f);if(err)errs.push(err);if(list.length)f({peers:list.map(x=>({peer:x.mid,isMe:x.mid===mid,sameTab:x.mid===mid,presence:x.pres||{}}))})},
    leave(){closed=true;clearTimeout(timer);try{peer&&peer.destroy()}catch(e){}}
  }}
window.PeerRoom={use:async()=>{if(typeof Peer!=="function")throw new Error("peerjs");const lobby=room("lobby");lobby.join=async n=>room(n);return lobby}};
addEventListener("pagehide",()=>{});
})();
