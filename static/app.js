"use strict";
const $ = id => document.getElementById(id);
const role = document.body.dataset.role;
const LIMIT = 5 * 1024 * 1024;
let ws, peer, channel, stream, sid, ready = false, ended = true, iceQueue = [];
let pendingOut = null, pendingIn = null, downloadURL = null, serial = Promise.resolve();
let negotiation = false, pendingReady = false;
const notice = text => { $("notice").textContent = text; };
const connection = text => { $("connection").textContent = text; };
function status(text, live = false) {
  $("status").textContent = text;
  $("status-dot").classList.toggle("live", live);
}
function addMessage(author, text) {
  const p = document.createElement("p"), bold = document.createElement("strong");
  bold.textContent = author + ": ";
  p.append(bold, document.createTextNode(text));
  $("messages").append(p);
  while ($("messages").childElementCount > 100) $("messages").firstElementChild.remove();
  $("messages").scrollTop = $("messages").scrollHeight;
}
async function api(path, method = "GET", body) {
  const opts = {method, credentials:"same-origin"};
  if (body !== undefined) {
    opts.headers = {"Content-Type":"application/json"};
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(path, opts);
  const val = await res.json();
  if (!res.ok) throw new Error(typeof val.detail === "string" ? val.detail : "Request failed");
  return val;
}
function sendSignal(data) {
  if (ws?.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function sendData(data) {
  if (channel?.readyState !== "open") return false;
  channel.send(JSON.stringify(data));
  return true;
}
function toggleData(enabled) {
  for (const id of ["chat-text","chat-send","file-input","offer-file","diagnostics"]) {
    if ($(id)) $(id).disabled = !enabled;
  }
  if ($("share")) $("share").disabled = !enabled || !!stream;
}
function cleanup(reason = "Session ended") {
  if (ended) return;
  ended = true; ready = false; negotiation = false; pendingReady = false;
  if (stream) { for (const track of stream.getTracks()) track.stop(); stream = null; }
  if (channel) { channel.onclose = null; channel.close(); channel = null; }
  if (peer) { peer.close(); peer = null; }
  if (ws) { ws.onclose = null; ws.close(); ws = null; }
  sid = null; iceQueue = []; pendingIn = null; pendingOut = null;
  toggleData(false);
  $("file-offer").hidden = true;
  $("file-status").textContent = "";
  $("file-input").value = "";
  $("downloads").replaceChildren();
  if (downloadURL) { URL.revokeObjectURL(downloadURL); downloadURL = null; }
  const video = $("remote-video") || $("local-video");
  video.srcObject = null; video.hidden = true;
  $("screen-placeholder").hidden = false;
  connection(reason); status("Disconnected");
  notice(reason);
  if ($("create")) { $("create").disabled = false; $("invite-box").hidden = true; $("invite-url").value = ""; }
  if (role === "guest") { $("workspace").hidden = true; $("welcome").hidden = false; $("join").disabled = true; }
}
async function endSession() {
  if (ended) return;
  const oldSid = sid;
  sendSignal({type:"leave"});
  cleanup("Session ended");
  if (role === "operator" && oldSid) {
    try { await api("/api/sessions/"+encodeURIComponent(oldSid),"DELETE"); } catch (_) { /* peer may have already ended */ }
  }
}
function fail(message) {
  cleanup(message || "Connection failed");
}
function makePeer(servers) {
  if (!window.RTCPeerConnection) throw new Error("This browser does not support WebRTC");
  peer = new RTCPeerConnection({iceServers: servers});
  peer.onicecandidate = e => { if (e.candidate) sendSignal({type:"ice",candidate:e.candidate.toJSON()}); };
  peer.onconnectionstatechange = () => {
    if (!peer || ended) return;
    connection("Peer: "+peer.connectionState);
    if (peer.connectionState === "connected") status("Connected",true);
    else if (peer.connectionState === "failed") fail("Direct connection failed. Check HTTPS and TURN configuration.");
    else if (peer.connectionState === "disconnected") status("Connection interrupted");
  };
  peer.ontrack = e => {
    if (role !== "operator" || e.track.kind !== "video") return;
    const video = $("remote-video");
    video.srcObject = e.streams[0] || new MediaStream([e.track]);
    video.hidden = false; $("screen-placeholder").hidden = true;
  };
  peer.ondatachannel = e => {
    if (role === "operator" && e.channel.label === "nexus" && !channel) useChannel(e.channel);
    else e.channel.close();
  };
}
async function flushIce() {
  if (!peer?.remoteDescription) return;
  for (const c of iceQueue.splice(0)) await peer.addIceCandidate(c);
}
async function offer() {
  if (ended || negotiation || !peer) return;
  negotiation = true;
  try {
    await peer.setLocalDescription(await peer.createOffer());
    sendSignal({type:"offer",description:peer.localDescription.toJSON()});
  } catch (e) { fail(e.message); }
}
async function onReady() {
  if (ready || ended || !peer) return;
  ready = true;
  connection("Connecting peers…"); status("Connecting");
  if (role === "guest") {
    useChannel(peer.createDataChannel("nexus",{ordered:true}));
    await offer();
  }
}
async function signal(msg) {
  if (ended) return;
  if (msg.type === "joined") {
    makePeer(msg.iceServers || []);
    status("Waiting for peer"); connection("Waiting for the other participant");
    if (msg.ready || pendingReady) { pendingReady = false; await onReady(); }
  } else if (msg.type === "ready") {
    if (peer) await onReady(); else pendingReady = true;
  } else if (msg.type === "offer" && role === "operator" && peer) {
    await peer.setRemoteDescription(msg.description);
    await flushIce();
    await peer.setLocalDescription(await peer.createAnswer());
    sendSignal({type:"answer",description:peer.localDescription.toJSON()});
  } else if (msg.type === "answer" && role === "guest" && peer) {
    await peer.setRemoteDescription(msg.description);
    await flushIce();
    negotiation = false;
  } else if (msg.type === "ice" && peer) {
    if (peer.remoteDescription) await peer.addIceCandidate(msg.candidate);
    else if (iceQueue.length < 128) iceQueue.push(msg.candidate);
  } else if (msg.type === "ended" || msg.type === "error") {
    cleanup(msg.reason || msg.message || "Session ended");
  }
}
function connect(session, token) {
  ended = false; sid = session; ready = false; pendingReady = false; serial = Promise.resolve();
  $("messages").replaceChildren();
  status("Connecting"); connection("Connecting to signalling server");
  ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://")+location.host+"/ws");
  ws.onopen = () => sendSignal({type:"join",session,role,...(role==="guest"?{token}:{})});
  ws.onmessage = e => { serial = serial.then(() => signal(JSON.parse(e.data))).catch(err=>fail(err.message)); };
  ws.onclose = () => cleanup("Connection closed");
  ws.onerror = () => fail("Could not connect to the signalling server");
}
function useChannel(dc) {
  channel = dc; dc.binaryType = "arraybuffer";
  dc.onopen = () => { toggleData(true); status("Connected",true); connection("Peer connected"); };
  dc.onclose = () => { if (!ended) fail("Peer data channel closed"); };
  dc.onmessage = e => {
    try { receiveData(e.data); } catch (_) { fail("Peer sent an invalid file or message"); }
  };
}
function fileStatus(text) { $("file-status").textContent = text; }
function clearIncoming() { pendingIn = null; $("file-offer").hidden = true; }
function safeName(name) { return String(name).replace(/[\x00-\x1f\x7f/\\]/g,"_").slice(0,120) || "file"; }
function receiveData(data) {
  if (data instanceof ArrayBuffer) {
    if (!pendingIn?.accepted || pendingIn.received + data.byteLength > pendingIn.size || data.byteLength > 16384) {
      throw new Error("Unexpected transfer data");
    }
    pendingIn.parts.push(data);
    pendingIn.received += data.byteLength;
    fileStatus("Receiving "+Math.round(pendingIn.received/Math.max(1,pendingIn.size)*100)+"%");
    return;
  }
  if (typeof data !== "string" || data.length > 4096) return;
  const msg = JSON.parse(data);
  if (msg.type === "chat" && typeof msg.text === "string" && msg.text.length <= 1000) {
    addMessage("Peer", msg.text);
  } else if (msg.type === "file-offer") {
    if (typeof msg.id !== "string" || msg.id.length > 80 || typeof msg.name !== "string" ||
        !Number.isSafeInteger(msg.size) || msg.size < 0 || msg.size > LIMIT) return;
    if (pendingIn) { sendData({type:"file-decline",id:msg.id}); return; }
    pendingIn = {id:msg.id,name:safeName(msg.name),size:msg.size,accepted:false,parts:[],received:0};
    $("file-offer-text").textContent = "Peer offers "+pendingIn.name+" ("+Math.ceil(msg.size/1024)+" KB).";
    $("file-offer").hidden = false;
  } else if (msg.type === "file-accept" && pendingOut?.id === msg.id && !pendingOut.sending) {
    pendingOut.sending = true;
    transmitFile(pendingOut).catch(e=>{ fileStatus(e.message); pendingOut=null; });
  } else if (msg.type === "file-decline" && pendingOut?.id === msg.id && !pendingOut.sending) {
    pendingOut = null; fileStatus("Peer declined the file.");
  } else if (msg.type === "file-end" && pendingIn?.id === msg.id && pendingIn.accepted) {
    if (pendingIn.received !== pendingIn.size) throw new Error("Incomplete file");
    if (downloadURL) URL.revokeObjectURL(downloadURL);
    downloadURL = URL.createObjectURL(new Blob(pendingIn.parts,{type:"application/octet-stream"}));
    const a = document.createElement("a");
    a.href = downloadURL; a.download = pendingIn.name; a.textContent = "Download "+pendingIn.name;
    $("downloads").replaceChildren(a); fileStatus("File received. Click Download to save it.");
    clearIncoming();
  }
}
async function transmitFile(transfer) {
  const dc = channel;
  for (let offset=0;offset<transfer.file.size;offset+=16384) {
    let wait = Date.now();
    while (dc?.readyState === "open" && dc.bufferedAmount > 262144) {
      if (Date.now()-wait > 15000) throw new Error("Transfer paused too long");
      await new Promise(r=>setTimeout(r,50));
    }
    if (ended || dc !== channel || dc.readyState !== "open") throw new Error("Transfer disconnected");
    const bytes = await transfer.file.slice(offset,offset+16384).arrayBuffer();
    if (ended || dc !== channel || dc.readyState !== "open") throw new Error("Transfer disconnected");
    dc.send(bytes);
    fileStatus("Sending "+Math.round(Math.min(transfer.file.size,offset+16384)/transfer.file.size*100)+"%");
  }
  sendData({type:"file-end",id:transfer.id});
  pendingOut = null; fileStatus("File sent.");
}
$("chat-form").addEventListener("submit",e=>{
  e.preventDefault();
  const text = $("chat-text").value.trim().slice(0,1000);
  if (text && sendData({type:"chat",text})) { addMessage("You",text); $("chat-text").value=""; }
});
$("offer-file").addEventListener("click",()=>{
  const file = $("file-input").files[0];
  if (!file) return fileStatus("Select a file first.");
  if (file.size > LIMIT) return fileStatus("File exceeds the 5 MB limit.");
  if (pendingOut) return fileStatus("Wait for the previous offer to finish.");
  const id = crypto.randomUUID();
  const sent = sendData({type:"file-offer",id,name:safeName(file.name),size:file.size});
  if (sent) { pendingOut={id,file,sending:false}; fileStatus("Waiting for peer approval…"); }
});
$("accept-file").addEventListener("click",()=>{
  if (pendingIn && sendData({type:"file-accept",id:pendingIn.id})) {
    pendingIn.accepted=true; $("file-offer").hidden=true; fileStatus("Waiting for file data…");
  }
});
$("decline-file").addEventListener("click",()=>{
  if (pendingIn) sendData({type:"file-decline",id:pendingIn.id});
  clearIncoming(); fileStatus("File offer declined.");
});
$("end").addEventListener("click",endSession);
window.addEventListener("pagehide",()=>{ if(!ended){sendSignal({type:"leave"});cleanup("Page closed");} });

if (role === "operator") {
  function showWorkspace(result = {}) { $("login").hidden=true; $("workspace").hidden=false; $("logout").hidden=!!result.local; }
  $("login").hidden=true;
  const operatorKey = new URLSearchParams(location.hash.slice(1)).get("operator");
  if (operatorKey !== null) {
    history.replaceState(null, "", location.pathname + location.search);
    api("/api/me").then(showWorkspace).catch(async () => {
      try {
        if (location.protocol !== "https:" || !operatorKey) {
          throw new Error("Open your private operator link over HTTPS.");
        }
        await api("/api/login", "POST", {password: operatorKey});
        showWorkspace();
      } catch (error) {
        $("login").hidden = false;
        $("login-error").textContent = error.message;
      }
    });
  } else {
    api("/api/me").then(showWorkspace).catch(async () => {
      try { showWorkspace(await api("/api/local-login", "POST")); }
      catch (_) { $("login").hidden = false; }
    });
  }
  $("login-form").addEventListener("submit",async e=>{
    e.preventDefault(); $("login-error").textContent="";
    try { await api("/api/login","POST",{password:$("password").value}); $("password").value=""; showWorkspace(); }
    catch(err){ $("login-error").textContent=err.message; }
  });
  $("create").addEventListener("click",async()=>{
    $("create").disabled=true;
    try {
      const data=await api("/api/sessions","POST");
      const url = new URL("/support",location.origin);
      url.hash = new URLSearchParams({session:data.session,token:data.invite}).toString();
      $("invite-url").value=url.toString(); $("invite-box").hidden=false;
      notice("Invitation created. Send the link to your recipient.");
      connect(data.session);
    } catch(e) { notice(e.message); $("create").disabled=false; }
  });
  $("copy").addEventListener("click",async()=>{
    try { await navigator.clipboard.writeText($("invite-url").value); notice("Invitation copied."); }
    catch (_) { $("invite-url").select(); notice("Select and copy the invitation link."); }
  });
  $("logout").addEventListener("click",async()=>{
    await endSession();
    try { await api("/api/logout","POST"); location.reload(); } catch(e){ notice(e.message); }
  });
} else {
  const link = new URLSearchParams(location.hash.slice(1));
  if (!link.get("session") || !link.get("token")) { $("join").disabled=true; notice("Invitation missing. Ask the operator for a new link."); }
  if (!window.isSecureContext) { $("join").disabled=true; notice("A secure HTTPS connection is required (localhost is supported for testing)."); }
  $("join").addEventListener("click",()=>{
    $("join").disabled=true; $("welcome").hidden=true; $("workspace").hidden=false;
    history.replaceState(null,"",location.pathname);
    connect(link.get("session"),link.get("token"));
  });
  $("share").addEventListener("click",async()=>{
    if (!peer || ended || stream || negotiation) return;
    if (!navigator.mediaDevices?.getDisplayMedia) { connection("Screen sharing is unavailable in this browser."); return; }
    $("share").disabled=true;
    try {
      const chosen=await navigator.mediaDevices.getDisplayMedia({video:{frameRate:{ideal:15,max:30}},audio:false});
      if (ended || !peer) { chosen.getTracks().forEach(t=>t.stop()); return; }
      stream=chosen;
      for (const track of stream.getVideoTracks()) {
        track.addEventListener("ended",()=>endSession(),{once:true});
        peer.addTrack(track,stream);
      }
      $("local-video").srcObject=stream; $("local-video").hidden=false; $("screen-placeholder").hidden=true;
      await offer(); connection("Sharing your selected screen");
    } catch(e) { if(!ended){$("share").disabled=false;connection("Screen sharing not started.");} }
  });
  $("diagnostics").addEventListener("click",()=>{
    const text="Browser info (shared voluntarily): "+navigator.platform+" · viewport "+innerWidth+"×"+innerHeight+" · language "+navigator.language;
    if(sendData({type:"chat",text})) addMessage("You",text);
  });
}
