# test-duet: nhắn tin với Claude Code từ điện thoại

Repo thử nghiệm Claude Duet. Bản MVP này cho phép nhắn tin từ điện thoại tới
Claude Code đang chạy trên máy tính (trong thư mục dự án bạn mở bằng VS Code),
và xem câu trả lời hiện dần theo thời gian thực. Toàn bộ viết bằng Rust.

## Kiến trúc

```
 Điện thoại (app Dioxus)  ──WebSocket──►  Relay  ◄──WebSocket──  Bridge (máy Windows)
                                         (axum)                     │
                                                                    ▼
                                                       claude -p --output-format stream-json
                                                       (chạy trong thư mục dự án)
```

| Thư mục | Vai trò |
|---|---|
| `crates/protocol` | Kiểu tin nhắn JSON dùng chung, kiểm tra mã ghép nối |
| `crates/relay` | Server WebSocket nhỏ: một bridge, nhiều điện thoại, chỉ chuyển tin, không lưu nội dung |
| `crates/bridge` | Chạy trên máy tính: nhận tin, gọi Claude Code CLI, gửi từng đoạn trả lời về |
| `crates/client-core` | Lõi app: trạng thái khung chat và kết nối tới relay (không phụ thuộc giao diện) |
| `apps/mobile` | App Dioxus 0.7 (Android trước), dùng `client-core` |
| `web/index.html` | Bản web: một file HTML duy nhất, relay phục vụ ở địa chỉ gốc `/` |

Cách bridge gọi Claude Code:

- Mỗi tin nhắn là một lượt `claude -p --output-format stream-json --verbose --include-partial-messages`,
  nội dung câu hỏi đưa vào qua stdin.
- Từ lượt thứ hai, bridge thêm `--resume <session_id>` để Claude nhớ cuộc trò chuyện.
  Nút **Mới** trên app bắt đầu session mới. Claude Code lưu các session này như session
  thường, nên bạn có thể mở lại trên máy bằng `claude --resume`.
- Nút **Dừng** tắt tiến trình Claude Code đang chạy.
- Mỗi lần Claude dùng công cụ (đọc file, chạy lệnh...) hiện thành một dòng nhỏ có biểu tượng ⚙.

> **Lưu ý về hạn mức:** mỗi tin nhắn bạn gửi từ điện thoại là một lượt Claude Code
> thật trên máy bạn, nên tính vào hạn mức gói Claude Code (hoặc API key) đang đăng nhập
> trên máy đó, giống như khi bạn gõ trực tiếp trong VS Code.

## Bảo mật

- Relay, bridge và app dùng chung một **mã ghép nối** (`DUET_TOKEN`), gửi qua header
  `Authorization: Bearer ...`. Mã đặt trong file `.env` (đã nằm trong `.gitignore`).
  **Không commit** mã vào repo này vì repo đang public.
- Ai có mã và địa chỉ relay là sai khiến được Claude Code trên máy bạn. Hãy dùng mã dài,
  ngẫu nhiên, và đừng mở relay ra Internet bằng `ws://` trần.
- Quyền của Claude Code do `CLAUDE_PERMISSION_MODE` quyết định. Nếu không đặt, ở chế độ
  `-p` Claude **không** được sửa file hay chạy lệnh cần xin phép, nên chỉ đọc và trả lời.
  Đặt `CLAUDE_PERMISSION_MODE=acceptEdits` nếu muốn cho phép sửa file.
  Cân nhắc kỹ trước khi dùng `bypassPermissions`.

## Chạy relay và bridge trên Windows

Cần: [Rust](https://rustup.rs) và Claude Code CLI đã cài, đã đăng nhập (chạy được
`claude` trong terminal là ổn).

1. Clone repo và build:

   ```powershell
   git clone https://github.com/maisonlam90/test-duet
   cd test-duet
   cargo build --release
   ```

2. Tạo mã ghép nối ngẫu nhiên:

   ```powershell
   [guid]::NewGuid().ToString("N") + [guid]::NewGuid().ToString("N")
   ```

3. Chép `.env.example` thành `.env` rồi sửa: dán mã vào `DUET_TOKEN`, đặt `PROJECT_DIR`
   là thư mục dự án bạn đang mở trong VS Code.

4. Mở hai terminal ở thư mục `test-duet`:

   ```powershell
   # Terminal 1: relay
   .\target\release\duet-relay.exe

   # Terminal 2: bridge
   .\target\release\duet-bridge.exe
   ```

   Relay in ra `relay đang chạy tại ws://0.0.0.0:8787/ws`, bridge in ra
   `đã kết nối relay`. Lần đầu Windows có thể hỏi cho phép relay mở cổng mạng.

Bridge tự tìm `claude.exe` (bản cài native) hoặc `claude.cmd` (cài qua npm) trong PATH.
Nếu không tìm thấy, đặt `CLAUDE_BIN` là đường dẫn đầy đủ.

### Điện thoại kết nối tới relay bằng cách nào

- **Cùng Wi-Fi:** dùng địa chỉ IP LAN của máy tính, ví dụ `ws://192.168.1.10:8787/ws`
  (xem bằng `ipconfig`).
- **Ở ngoài:** cách đơn giản và an toàn là [Tailscale](https://tailscale.com) trên cả máy
  tính và điện thoại, rồi dùng IP Tailscale của máy tính.
- **Relay trên VPS:** chạy `duet-relay` trên server, đặt sau reverse proxy có TLS
  (Caddy, Nginx) để dùng `wss://`, rồi trỏ `RELAY_URL` của bridge và app về đó.

## Bản web: mở trình duyệt là nhắn tin được

Relay phục vụ sẵn trang chat ở địa chỉ gốc, không cần build gì thêm.

1. Chạy relay (và bridge nếu muốn nói chuyện với Claude Code thật) như phần trên.
2. Trên điện thoại hoặc máy tính, mở `http://<IP máy tính>:8787/`
   (trên chính máy đó: `http://localhost:8787/`).
3. Nhập mã ghép nối rồi bấm **Kết nối**. Enter để gửi, Shift+Enter để xuống dòng.

Trình duyệt không gửi được header `Authorization` qua WebSocket, nên trang web gửi mã
ghép nối trong tin nhắn đầu tiên (`{"type":"auth",...}`). Relay đóng kết nối ngay nếu mã sai.
Trang chạy qua `http://` nên mã đi dạng chữ thường: chỉ dùng trong mạng LAN, Tailscale,
hoặc đặt relay sau HTTPS.

### Thử ngay, không cần Claude Code

- **Relay chế độ demo:** `.\target\release\duet-relay.exe --demo` (hoặc đặt `DUET_DEMO=1`).
  Khi chưa có bridge, relay tự trả lời giả lập để thử giao diện. Khi bridge kết nối,
  tin nhắn lại đi tới Claude Code thật.
- **Demo ngay trong trình duyệt:** nút **Thử demo ngay** trên trang, không cần mã ghép nối
  và không gửi gì đi đâu.

## Build app điện thoại (Android)

App dùng [Dioxus 0.7](https://dioxuslabs.com). Cần trên máy build:

1. Android Studio, cài thêm Android SDK, **NDK**, và một emulator hoặc điện thoại bật USB debugging.
2. Biến môi trường `ANDROID_HOME` (thư mục SDK), `ANDROID_NDK_HOME` (thư mục NDK),
   và `JAVA_HOME` trỏ tới JDK đi kèm Android Studio.
3. Target Rust cho Android và công cụ `dx`:

   ```powershell
   rustup target add aarch64-linux-android x86_64-linux-android
   cargo install dioxus-cli --version "^0.7" --locked
   ```

4. Chạy thử trên emulator hoặc điện thoại đang cắm:

   ```powershell
   cd apps\mobile
   dx serve --platform android
   ```

   Đóng gói APK: `dx bundle --platform android --release`.

Muốn điền sẵn địa chỉ relay trong app, đặt biến `DUET_RELAY_URL` lúc build
(ví dụ `$env:DUET_RELAY_URL="ws://100.64.0.5:8787/ws"`). Mã ghép nối luôn nhập tay
trên điện thoại, không đóng gói vào app.

Thử nhanh không cần điện thoại: `cargo run -p duet-mobile` mở cùng giao diện thành
một cửa sổ trên máy tính.

## Kiểm thử

```powershell
cargo test
```

Gồm test giao thức, test relay qua WebSocket thật (cả đăng nhập kiểu trình duyệt,
trang web ở `/` và chế độ demo), test lõi khung chat, và một test
đầu-cuối: điện thoại → relay → bridge → một "claude" giả in luồng JSON → điện thoại,
kiểm tra cả việc nối session bằng `--resume`. Test đầu-cuối chỉ chạy trên Linux/macOS.

## Giới hạn của bản MVP

- Một relay phục vụ một bridge (một máy, một thư mục dự án). Bridge mới kết nối sẽ thay bridge cũ.
- Mỗi lúc chỉ chạy một lượt. Chưa duyệt quyền từ điện thoại khi Claude cần xin phép.
- Lịch sử chat chỉ nằm trong app khi đang mở, chưa lưu lại.
- Chưa build và chạy thử trên điện thoại thật hay iOS.
- Bản web chưa có giao diện Dioxus: đó là một trang HTML viết tay, cùng giao thức và cùng
  cách hiển thị với app.
