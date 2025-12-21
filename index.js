require('dotenv').config();
const express = require('express');
const mqtt = require('mqtt');
const { WebSocketServer } = require('ws');
const mysql = require('mysql2');
const cors = require('cors');
const axios = require('axios');
const multer = require('multer');
const path = require('path');
const fs = require('fs');

const app = express();
app.use(cors());
app.use(express.json());

// จัดการโฟลเดอร์เก็บรูปภาพ
const uploadDir = 'uploads';
if (!fs.existsSync(uploadDir)) {
    fs.mkdirSync(uploadDir);
}
app.use('/uploads', express.static('uploads'));

// --- 1. การเชื่อมต่อ MySQL ---
const pool = mysql.createPool({
    host: process.env.DB_HOST || 'localhost',
    user: process.env.DB_USER || 'root',
    password: process.env.DB_PASS || '',
    database: process.env.DB_NAME || 'smart_farm_system',
    waitForConnections: true,
    connectionLimit: 10
});
const db = pool.promise();

// --- 2. ตั้งค่าการอัปโหลดไฟล์ ---
const storage = multer.diskStorage({
    destination: (req, file, cb) => cb(null, 'uploads/'),
    filename: (req, file, cb) => cb(null, Date.now() + path.extname(file.originalname))
});
const upload = multer({ storage: storage });

// --- 3. ฟังก์ชันส่ง Line OA (Push Message) ---
const sendLineOA = async (targetLineUserId, message) => {
    const ACCESS_TOKEN = process.env.LINE_OA_ACCESS_TOKEN?.trim();
    if (!ACCESS_TOKEN || !targetLineUserId) return;
    try {
        await axios.post('https://api.line.me/v2/bot/message/push', {
            to: targetLineUserId,
            messages: [{ type: 'text', text: message }]
        }, {
            headers: {
                'Content-Type': 'application/json',
                'Authorization': `Bearer ${ACCESS_TOKEN}`
            }
        });
        console.log(`✅ Message sent to: ${targetLineUserId}`);
    } catch (err) { 
        console.error('❌ Line Push Error:', err.response ? err.response.data : err.message); 
    }
};

// --- 4. LINE Webhook ---
app.post('/webhook', async (req, res) => {
    try {
        const events = req.body.events;
        if (!events) return res.sendStatus(200);

        for (let event of events) {
            if (event.type === 'message' && event.message.type === 'text') {
                const lineId = event.source.userId;
                const userMsg = event.message.text.trim().toLowerCase();

                if (['id', 'ขอไอดี', 'รหัส', 'my id'].includes(userMsg)) {
                    const replyText = `🆔 รหัสลงทะเบียนของคุณคือ:\n\n${lineId}\n\nคัดลอกรหัสนี้ไปกรอกในหน้า Register ได้เลยครับ!`;
                    await sendLineOA(lineId, replyText);
                }
            }
        }
        res.sendStatus(200);
    } catch (err) {
        console.error("❌ Webhook Error:", err.message);
        res.sendStatus(500);
    }
});

// --- 5. API Routes ---

// Login
app.post('/api/auth/login', async (req, res) => {
    const { username, password } = req.body;
    try {
        const [users] = await db.query(
            "SELECT id, username FROM users WHERE username = ? AND password = ?", 
            [username, password]
        );
        if (users.length > 0) {
            res.json({ success: true, user: users[0] });
        } else {
            res.status(401).json({ error: "Username หรือ Password ไม่ถูกต้อง" });
        }
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// Register
app.post('/api/auth/register', async (req, res) => {
    const { username, password, line_user_id, serial_number } = req.body;
    if (!username || !password || !serial_number) {
        return res.status(400).json({ error: "กรุณากรอกข้อมูลให้ครบถ้วน" });
    }
    try {
        const [existing] = await db.query("SELECT id FROM users WHERE username = ?", [username]);
        if (existing.length > 0) return res.status(400).json({ error: "Username นี้ถูกใช้แล้ว" });

        const [uResult] = await db.query(
            "INSERT INTO users (username, password, line_user_id) VALUES (?, ?, ?)",
            [username, password, line_user_id]
        );
        const newUserId = uResult.insertId;

        await db.query(
            "INSERT INTO devices (serial_number, user_id, device_name) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE user_id = ?",
            [serial_number, newUserId, `Device_${serial_number}`, newUserId]
        );

        res.json({ success: true, message: "ลงทะเบียนสำเร็จ" });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ดึงรายการพืชตาม User ID
app.get('/api/plants/:userId', async (req, res) => {
    try {
        const { userId } = req.params;
        const [results] = await db.query(
            "SELECT * FROM plants WHERE user_id = ? ORDER BY id DESC", 
            [userId]
        );
        res.json(results);
    } catch (err) { 
        console.error("❌ SQL ERROR (Fetch Plants):", err.message);
        res.status(500).json({ error: err.message }); 
    }
});

// เพิ่มพืชใหม่
app.post('/api/plants', upload.single('image'), async (req, res) => {
    const { user_id, name, ideal_temp } = req.body;
    const img_path = req.file ? req.file.filename : null;
    try {
        const [result] = await db.query(
            "INSERT INTO plants (user_id, name, ideal_temp, img_path) VALUES (?, ?, ?, ?)", 
            [user_id, name, ideal_temp, img_path]
        );
        res.json({ success: true, id: result.insertId });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ลบพืช
app.delete('/api/plants/:id', async (req, res) => {
    try {
        await db.query("DELETE FROM plants WHERE id = ?", [req.params.id]);
        res.json({ success: true });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// 📊 ประวัติ Sensor (แก้ไขให้ดึงจากตาราง sensor_logs ที่สร้างใหม่)
app.get('/api/history/:sn', async (req, res) => {
    try {
        const [rows] = await db.query(
            "SELECT log_id as id, temperature_value as temp, humidity_value as hum, door_status as door, recorded_at as created_at FROM sensor_logs WHERE device_serial = ? ORDER BY recorded_at DESC LIMIT 100", 
            [req.params.sn]
        );
        res.json(rows);
    } catch (err) { 
        console.error("❌ SQL ERROR (Fetch History):", err.message);
        res.status(500).json({ error: err.message }); 
    }
});

// --- 6. WebSocket & MQTT Server ---
const PORT = process.env.PORT || 3000;
const server = app.listen(PORT, () => console.log(`🚀 Backend running on port ${PORT}`));

const wss = new WebSocketServer({ server });
const broadcast = (data) => {
    wss.clients.forEach(client => { if (client.readyState === 1) client.send(JSON.stringify(data)); });
};

const mqttClient = mqtt.connect(process.env.MQTT_BROKER || 'ws://localhost:9001/mqtt');
let lastAlertTimes = {}; 

mqttClient.on('connect', () => {
    console.log('✅ MQTT Connected');
    mqttClient.subscribe(process.env.MQTT_TOPIC || 'esp32/sensor');
});

mqttClient.on('message', async (topic, message) => {
    try {
        const data = JSON.parse(message.toString());
        const sn = data.sn; 
        broadcast(data);
        if (!sn) return;

        // 💾 บันทึกประวัติลงในตารางใหม่ (sensor_logs)
        await db.query(
            "INSERT INTO sensor_logs (device_serial, temperature_value, humidity_value, door_status) VALUES (?, ?, ?, ?)", 
            [sn, data.temp, data.hum, data.door]
        );

        const [users] = await db.query(
            "SELECT u.id, u.line_user_id FROM users u JOIN devices d ON u.id = d.user_id WHERE d.serial_number = ?", 
            [sn]
        );

        if (users.length > 0) {
            const owner = users[0];
            const [plants] = await db.query("SELECT name, ideal_temp FROM plants WHERE user_id = ?", [owner.id]);
            const currentTime = Date.now();

            plants.forEach((plant) => {
                if (Number(data.temp) > Number(plant.ideal_temp)) {
                    const alertKey = `${owner.id}_${plant.name}`;
                    if (currentTime - (lastAlertTimes[alertKey] || 0) > 180000) {
                        const msg = `⚠️ แจ้งเตือนอุณหภูมิเกิน!\n🌿 พืช: ${plant.name}\n🔥 ปัจจุบัน: ${data.temp}°C (กำหนดไว้: ${plant.ideal_temp}°C)\n📍 อุปกรณ์: ${sn}`;
                        sendLineOA(owner.line_user_id, msg);
                        lastAlertTimes[alertKey] = currentTime;
                    }
                }
            });
        }
    } catch (e) { console.log('📩 MQTT Error:', e.message); }
});