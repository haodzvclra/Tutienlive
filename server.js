const express = require("express");
const http = require("http");
const path = require("path");
const { WebSocketServer } = require("ws");
const tiktokPkg = require("tiktok-live-connector");

const ConnectionClass = tiktokPkg.TikTokLiveConnection || tiktokPkg.WebcastPushConnection;
const WebcastEvent = tiktokPkg.WebcastEvent || {};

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

async function connectTikTok(rawUsername) {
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

  try {
    const conn = new ConnectionClass(username, { enableExtendedGiftInfo: true });
    activeTiktok = conn;

    const EV_GIFT = WebcastEvent.GIFT || "gift";
    const EV_LIKE = WebcastEvent.LIKE || "like";
    const EV_MEMBER = WebcastEvent.MEMBER || "member";
    const EV_CHAT = WebcastEvent.CHAT || "chat";
    const EV_END = WebcastEvent.STREAM_END || "streamEnd";

    conn.on(EV_MEMBER, (data) => {
      const userId = data.uniqueId || data.user?.uniqueId || "";
      const name = data.nickname || data.user?.nickname || userId || "Đạo Hữu";
      if (userId) broadcast({ type: "join", userId, name });
    });

    conn.on(EV_CHAT, (data) => {
      const userId = data.uniqueId || data.user?.uniqueId || "";
      const name = data.nickname || data.user?.nickname || userId || "Đạo Hữu";
      if (userId) broadcast({ type: "join", userId, name });
    });

    // 1 tim = 5 LC
    conn.on(EV_LIKE, (data) => {
      const userId = data.uniqueId || data.user?.uniqueId || "";
      const name = data.nickname || data.user?.nickname || userId || "Đạo Hữu";
      const count = Number(data.likeCount || 1);
      broadcast({
        type: "like",
        userId: userId || name,
        name,
        count,
        lc: count * 5
      });
    });

    // 1 xu = 1.000 LC (xử lý combo streak chuẩn không bị cộng trùng)
    conn.on(EV_GIFT, (data) => {
      const isStreak = data.giftType === 1 && !data.repeatEnd;
      if (isStreak) return;

      const userId = data.uniqueId || data.user?.uniqueId || "";
      const name = data.nickname || data.user?.nickname || userId || "Đạo Hữu";
      const diamond = Number(data.diamondCount || data.gift?.diamond_count || 1);
      const repeat = Number(data.repeatCount || 1);
      const coins = Math.max(1, diamond * repeat);
      const giftName = data.giftName || data.gift?.name || "Quà TikTok";

      broadcast({
        type: "gift",
        userId: userId || name,
        name,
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
    broadcast({
      type: "status",
      connected: false,
      message: `Không kết nối được @${username} (hãy chắc chắn kênh đang bật LIVE): ${err.message || err}`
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
      if (data.action === "connect") connectTikTok(data.username);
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
