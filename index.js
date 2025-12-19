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

// --- 1. การเชื่อมต่อ MySQL (Pool) ---
const db = mysql.createPool({
    host: process.env.DB_HOST || 'localhost',
    user: process.env.DB_USER || 'root',
    password: process.env.DB_PASS || '',
    database: process.env.DB_NAME || 'smart_farm',
    waitForConnections: true,
    connectionLimit: 10
});

// --- 2. ตั้งค่าการอัปโหลดไฟล์ ---
const storage = multer.diskStorage({
    destination: (req, file, cb) => cb(null, 'uploads/'),
    filename: (req, file, cb) => cb(null, Date.now() + path.extname(file.originalname))
});
const upload = multer({ storage: storage });

// --- 3. ฟังก์ชันส่งข้อความผ่าน Line OA (Messaging API) ---
const sendLineOA = async (message) => {
    const ACCESS_TOKEN = process.env.LINE_OA_ACCESS_TOKEN;
    const USER_ID = process.env.LINE_OA_USER_ID; 

    if (!ACCESS_TOKEN || !USER_ID) {
        console.log('⚠️ กรุณาตั้งค่า LINE_OA_ACCESS_TOKEN และ LINE_OA_USER_ID ใน .env');
        return;
    }

    try {
        await axios.post('https://api.line.me/v2/bot/message/push', {
            to: USER_ID,
            messages: [{
                type: 'text',
                text: message
            }]
        }, {
            headers: {
                'Content-Type': 'application/json',
                'Authorization': `Bearer ${ACCESS_TOKEN}`
            }
        });
        console.log('✅ Line OA Message Sent');
    } catch (err) {
        console.error('❌ Line OA Error:', err.response ? err.response.data : err.message);
    }
};

// --- 4. API Routes (REST) ---

// ดึงรายการพืช
app.get('/api/plants', (req, res) => {
    db.query("SELECT * FROM plants ORDER BY created_at DESC", (err, results) => {
        if (err) return res.status(500).json(err);
        res.json(results);
    });
});

// เพิ่มพืชใหม่
app.post('/api/plants', upload.single('image'), (req, res) => {
    const { name, ideal_temp } = req.body;
    const img_path = req.file ? req.file.filename : null;
    const sql = "INSERT INTO plants (name, ideal_temp, img_path) VALUES (?, ?, ?)";
    db.query(sql, [name, ideal_temp, img_path], (err, result) => {
        if (err) return res.status(500).json(err);
        res.json({ success: true, id: result.insertId });
    });
});

// ดึงประวัติ Sensor
app.get('/api/history', (req, res) => {
    const sql = "SELECT * FROM sensor_history ORDER BY created_at DESC LIMIT 100";
    db.query(sql, (err, results) => {
        if (err) return res.status(500).json(err);
        res.json(results);
    });
});

// --- 5. WebSocket Server ---
const PORT = process.env.PORT || 3000;
const server = app.listen(PORT, () => {
    console.log(`🚀 Backend running on port ${PORT}`);
});

const wss = new WebSocketServer({ server });
const broadcast = (data) => {
    wss.clients.forEach(client => {
        if (client.readyState === 1) client.send(JSON.stringify(data));
    });
};

// --- 6. MQTT & Alert Logic ---
const mqttClient = mqtt.connect(process.env.MQTT_BROKER || 'ws://broker.emqx.io:8083/mqtt');

// เก็บเวลาแจ้งเตือนล่าสุดของผักแต่ละชนิด (Key: ชื่อผัก, Value: timestamp)
let lastAlertTimes = {}; 

mqttClient.on('connect', () => {
    console.log('✅ MQTT Connected');
    mqttClient.subscribe(process.env.MQTT_TOPIC || 'esp32/sensor');
});

mqttClient.on('message', (topic, message) => {
    try {
        const data = JSON.parse(message.toString());
        
        // 1. ส่งข้อมูล Real-time ไปที่หน้า React Dashboard
        broadcast(data);

        // 2. บันทึกลงตาราง sensor_history
        db.query("INSERT INTO sensor_history (temp, hum, door) VALUES (?, ?, ?)", 
            [data.temp, data.hum, data.door]);

        // 3. ระบบแจ้งเตือนอุณหภูมิผัก (เช็คทุก 3 นาที)
        db.query("SELECT name, ideal_temp FROM plants", (err, plants) => {
            if (err || !plants) return;

            const currentTime = Date.now();
            const alertInterval = 3 * 60 * 1000; // 3 นาที

            plants.forEach((plant) => {
                const currentTemp = Number(data.temp);
                const idealTemp = Number(plant.ideal_temp);
                const diff = (currentTemp - idealTemp).toFixed(1);

                // ถ้าอุณหภูมิปัจจุบันสูงกว่าค่าที่เหมาะสม
                if (currentTemp > idealTemp) {
                    const lastAlert = lastAlertTimes[plant.name] || 0;

                    // ส่งแจ้งเตือนถ้ายังไม่เคยส่ง หรือส่งครั้งล่าสุดเกิน 3 นาทีแล้ว
                    if (currentTime - lastAlert > alertInterval) {
                        const alertMsg = `📢 แจ้งเตือนอุณหภูมิผัก\n\n🌿 ชื่อผัก: ${plant.name}\n✅ เหมาะสม: ${idealTemp}°C\n🔥 ปัจจุบัน: ${currentTemp}°C\n⚠️ เกิน: ${diff}°C`;
                        
                        sendLineOA(alertMsg);
                        
                        // อัปเดตเวลาการส่งล่าสุดของผักชนิดนี้
                        lastAlertTimes[plant.name] = currentTime;
                    }
                }
            });
        });

    } catch (e) {
        console.log('📩 MQTT Message Error:', message.toString());
    }
});