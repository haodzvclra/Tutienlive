const express = require("express");
const http = require("http");
const { WebSocketServer } = require("ws");
const tiktokPkg = require("tiktok-live-connector");

const ConnectionClass = tiktokPkg.TikTokLiveConnection || tiktokPkg.WebcastPushConnection;
const WebcastEvent = tiktokPkg.WebcastEvent || {};
const SignConfig = tiktokPkg.SignConfig || null;

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: "/ws" });

app.use(express.static(__dirname));

let activeTiktok = null;
let currentUsername = "";

function broadcast(payload) {
  const msg = JSON.stringify(payload);
  wss.clients.forEach((client) => {
    if (client.readyState === 1) client.send(msg);
  });
}

async function connectTikTok(rawUsername, clientApiKey) {
  const username = String(rawUsername || "").trim().replace(/^@+/, "");
  if (!username) {
    broadcast({ type: "status", connected: false, message: "Vui lòng nhập ID TikTok hợp lệ!" });
    return;
  }

  if (activeTiktok) {
    try { activeTiktok.disconnect(); } catch (e) {}
    activeTiktok = null;
  }

  currentUsername = username;
  broadcast({ type: "status", connected: false, message: `Đang kết nối phòng LIVE @${username}...` });

  const apiKey = String(clientApiKey || process.env.EULER_API_KEY || "").trim();
  if (apiKey && SignConfig) {
    SignConfig.apiKey = apiKey;
  }

  try {
    // QUAN TRONG: Tat enableExtendedGiftInfo (false) de khong bi chan loi "Business plan" tren EulerStream Community!
    const opts = {
      enableExtendedGiftInfo: false,
      processInitialData: false
    };
    if (apiKey) opts.signApiKey = apiKey;

    const conn = new ConnectionClass(username, opts);
    activeTiktok = conn;

    const EV_GIFT = WebcastEvent.GIFT || "gift";
    const EV_LIKE = WebcastEvent.LIKE || "like";
    const EV_MEMBER = WebcastEvent.MEMBER || "member";
    const EV_CHAT = WebcastEvent.CHAT || "chat";
    const EV_END = WebcastEvent.STREAM_END || "streamEnd";

    const getAvatar = (d) =>
      d.profilePictureUrl ||
      d.user?.profilePicture?.url?.[0] ||
      d.user?.avatarThumb?.urlList?.[0] ||
      "";

    // Chi gui su kien chat kem avatar that (KHONG tu dong vao san khi chi luot vao phong!)
    conn.on(EV_CHAT, (data) => {
      const userId = data.uniqueId || data.user?.uniqueId || "";
      const name = data.nickname || data.user?.nickname || userId || "Đạo Hữu";
      const comment = String(data.comment || "").trim();
      const avatar = getAvatar(data);
      if (userId) broadcast({ type: "chat", userId, name, avatar, comment });
    });

    // 1 tim = 5 LC
    conn.on(EV_LIKE, (data) => {
      const userId = data.uniqueId || data.user?.uniqueId || "";
      const name = data.nickname || data.user?.nickname || userId || "Đạo Hữu";
      const count = Number(data.likeCount || 1);
      const avatar = getAvatar(data);
      broadcast({
        type: "like",
        userId: userId || name,
        name,
        avatar,
        count,
        lc: count * 5
      });
    });

    // 1 xu = 1.000 LC (xu ly combo streak chuan)
    conn.on(EV_GIFT, (data) => {
      const isStreak = data.giftType === 1 && !data.repeatEnd;
      if (isStreak) return;

      const userId = data.uniqueId || data.user?.uniqueId || "";
      const name = data.nickname || data.user?.nickname || userId || "Đạo Hữu";
      const avatar = getAvatar(data);
      const diamond = Number(data.diamondCount || data.gift?.diamond_count || 1);
      const repeat = Number(data.repeatCount || 1);
      const coins = Math.max(1, diamond * repeat);
      const giftName = data.giftName || data.gift?.name || "Quà TikTok";

      broadcast({
        type: "gift",
        userId: userId || name,
        name,
        avatar,
        coins,
        lc: coins * 1000,
        giftName
      });
    });

    conn.on(EV_END, () => {
      broadcast({ type: "status", connected: false, message: `Phòng LIVE @${username} đã kết thúc.` });
    });

    const state = await conn.connect();
    broadcast({
      type: "status",
      connected: true,
      username,
      roomId: state?.roomId || "",
      message: `Đã kết nối phòng LIVE @${username}! Tự động nhận tim (5 LC) & quà (1.000 LC/xu).`
    });
  } catch (err) {
    const rawMsg = err?.message || String(err);
    broadcast({
      type: "status",
      connected: false,
      message: `Lỗi kết nối @${username}: ${rawMsg}`
    });
  }
}

wss.on("connection", (ws) => {
  ws.send(JSON.stringify({
    type: "status",
    connected: Boolean(activeTiktok),
    username: currentUsername,
    message: activeTiktok
      ? `Đang kết nối phòng LIVE @${currentUsername}`
      : "Sẵn sàng kết nối TikTok LIVE! Nhập ID kênh đang phát LIVE."
  }));

  ws.on("message", (raw) => {
    try {
      const data = JSON.parse(raw.toString());
      if (data.action === "connect") connectTikTok(data.username, data.apiKey);
      else if (data.action === "disconnect" && activeTiktok) {
        try { activeTiktok.disconnect(); } catch (e) {}
        activeTiktok = null;
        broadcast({ type: "status", connected: false, message: "Đã ngắt kết nối TikTok LIVE." });
      }
    } catch (e) {}
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`TU TIEN LIVE Auto Server dang chay tai cong ${PORT}`);
});