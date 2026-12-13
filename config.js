// ===== ตั้งค่าแอปคาราโอเกะ =====
window.KARAOKE_CONFIG = {
  // คีย์ YouTube Data API (ไม่บังคับ)
  // ถ้าเว้นว่าง: ค้นเพลงผ่านเว็บกระจก YouTube ฟรี (ไม่ต้องมีบัญชี แต่บางวันอาจช้า/ล่ม)
  // ถ้าใส่คีย์: ค้นผ่าน YouTube โดยตรง เสถียรกว่า (~100 ครั้ง/วัน)
  YT_API_KEY: "",

  // ตัวกลางส่งข้อความระหว่างมือถือกับทีวี (ไม่ต้องแก้)
  BROKER: "wss://broker.hivemq.com:8884/mqtt",

  // ตัวกลางสั่งแอป YouTube ในทีวี (โหมดแอป YouTube)
  RELAY: "https://karaoke-tv-relay.onrender.com"
};
