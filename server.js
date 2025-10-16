require('dotenv').config();
const express = require('express');
const path = require('path');
const { Server } = require('socket.io');
const http = require('http');
const { Pool } = require('pg');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

const PORT = process.env.PORT || 3000;
const DATABASE_URL = process.env.DATABASE_URL || '';

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false }
});

const GROUP_ID = 'nhom_6_nguoi_v2';

async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS rotation_state (
      id TEXT PRIMARY KEY,
      data JSONB NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
  `);
  const res = await pool.query(`SELECT data FROM rotation_state WHERE id = $1`, [GROUP_ID]);
  if (res.rowCount === 0) {
    const defaultMembers = ["Tân", "Thành", "Hiệp", "Dương", "Huy", "Hiếu"];
    const data = { members: defaultMembers, head: 0 };
    await pool.query(`INSERT INTO rotation_state (id, data) VALUES ($1, $2::jsonb)`, [GROUP_ID, JSON.stringify(data)]);
    return data;
  } else return res.rows[0].data;
}

async function getState() {
  const res = await pool.query(`SELECT data FROM rotation_state WHERE id = $1`, [GROUP_ID]);
  if (res.rowCount === 0) {
    // Nếu bị xóa dữ liệu -> tạo lại nhóm mặc định
    console.log("⚠️ Không thấy dữ liệu, khởi tạo lại...");
    return await initDB();
  }
  return res.rows[0].data;
}


async function saveState(data) {
  await pool.query(`UPDATE rotation_state SET data = $2::jsonb, updated_at = NOW() WHERE id = $1`, [GROUP_ID, JSON.stringify(data)]);
}

function orderedMembers(data) {
  const { members, head } = data;
  return members.map((_, i) => members[(head + i) % members.length]);
}

app.use(express.static(path.join(__dirname, 'public')));

io.on('connection', async (socket) => {
  const data = await getState();

  // Đảm bảo có mảng history
  if (!data.history) data.history = [];

  io.to(socket.id).emit('state', {
    ordered: orderedMembers(data),
    current: data.members[data.head],
    next: data.members[(data.head + 1) % data.members.length],
    history: data.history
  });


  socket.on('advance', async () => {
  const curr = await getState();

  // Người vừa hoàn thành
  const prevIndex = curr.head;
  const prevName = curr.members[prevIndex];
  const now = new Date().toLocaleString('vi-VN', { timeZone: 'Asia/Ho_Chi_Minh' });

  // Lưu lại lịch sử hoàn thành
  if (!curr.history) curr.history = [];
  curr.history.unshift({ name: prevName, time: now });

  // Giới hạn chỉ giữ 20 bản ghi gần nhất (nếu bạn muốn)
  if (curr.history.length > 20) curr.history = curr.history.slice(0, 20);

  // Chuyển lượt
  curr.head = (curr.head + 1) % curr.members.length;
  await saveState(curr);

  io.emit('state', {
    ordered: orderedMembers(curr),
    current: curr.members[curr.head],
    next: curr.members[(curr.head + 1) % curr.members.length],
    history: curr.history
  });
});

});

(async () => {
  try {
    await initDB();
    server.listen(PORT, () => console.log('Server listening on port', PORT));
  } catch (err) {
    console.error('Failed to init:', err);
    process.exit(1);
  }
})();
