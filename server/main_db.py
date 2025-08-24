import logging
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from sqlmodel import select
from typing import Dict, Set, Optional, List
from .db import init_db, get_session
from .models import User, Message
from contextlib import asynccontextmanager
from server.admin import router as admin_router

# --- Инициализация приложения ---
app = FastAPI(title="Socket Chat DB", lifespan=lambda app: lifespan_context(app))
app.include_router(admin_router, prefix="/admin")

# --- Настройка CORS ---
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Настройка логирования ---
logger = logging.getLogger("chat")
logger.setLevel(logging.INFO)
formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')

file_handler = logging.FileHandler("chat.log")
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

def log_message(room: str, user: str, message: str):
    """Логирование сообщений и событий"""
    msg = f"[{room}] {user}: {message}"
    logger.info(msg)

# --- Контекст запуска приложения ---
@asynccontextmanager
async def lifespan_context(app: FastAPI):
    init_db()
    log_message("system", "system", "Server started and database initialized")
    yield
    log_message("system", "system", "Server shutting down")
    print("App shutting down")

# --- Класс управления подключениями ---
class ConnectionManager:
    def __init__(self):
        self.rooms: Dict[str, Set[WebSocket]] = {
            "room1": set(),
            "room2": set(),
            "room3": set()
        }
        self.usernames: Dict[WebSocket, str] = {}  # сохраняем ник для каждого сокета

    async def connect(self, websocket: WebSocket, room: str, username: Optional[str] = None):
        """Добавление нового WebSocket клиента"""
        await websocket.accept()
        if room not in self.rooms:
            self.rooms[room] = set()
            log_message("system", "system", f"Создана новая комната: {room}")
        self.rooms[room].add(websocket)
        self.usernames[websocket] = username or "Anon"
        log_message(room, "system", f"Подключение: {websocket.client} как {self.usernames[websocket]}")
        await self.send_system_message(room, f"Пользователь {self.usernames[websocket]} подключился!")

    def disconnect(self, websocket: WebSocket, room: str):
        """Удаление WebSocket клиента"""
        if room in self.rooms and websocket in self.rooms[room]:
            self.rooms[room].discard(websocket)
            user = self.usernames.get(websocket, "Anon")
            log_message(room, "system", f"Отключение: {websocket.client} ({user})")
            del self.usernames[websocket]
            if not self.rooms[room]:
                log_message(room, "system", f"Комната пуста, удаляем: {room}")
                del self.rooms[room]

    async def broadcast(self, room: str, message: dict):
        """Отправка сообщения всем участникам комнаты"""
        if room not in self.rooms:
            log_message("system", "system", f"Попытка отправки в несуществующую комнату: {room}")
            return
        to_remove = []
        for ws in list(self.rooms[room]):
            try:
                await ws.send_json(message)
            except Exception as e:
                log_message(room, "system", f"Ошибка отправки сообщения: {e}")
                to_remove.append(ws)
        for ws in to_remove:
            self.disconnect(ws, room)

    async def send_system_message(self, room: str, text: str):
        """Отправка системного уведомления всем"""
        payload = {
            "id": -1,
            "user": "system",
            "text": text,
            "room": room,
            "ts": "system",
        }
        await self.broadcast(room, payload)

    async def send_private_message(self, websocket: WebSocket, text: str, sender: str):
        """Отправка личного сообщения пользователю"""
        payload = {
            "id": -1,
            "user": f"{sender} (private)",
            "text": text,
            "room": "private",
            "ts": "system",
        }
        try:
            await websocket.send_json(payload)
        except Exception as e:
            log_message("system", "system", f"Ошибка отправки приватного сообщения: {e}")

# --- Создание менеджера подключений ---
manager = ConnectionManager()

# --- Эндпоинты ---
@app.get("/health")
async def health():
    """Проверка работоспособности сервера"""
    log_message("system", "system", "Health check")
    return {"ok": True}

@app.get("/history/{room}")
async def history(room: str, limit: int = 100):
    """История сообщений комнаты"""
    limit = max(1, min(limit, 500))
    with get_session() as ses:
        messages = ses.exec(
            select(Message)
            .where(Message.room == room)
            .order_by(Message.created_at)
            .limit(limit)
        ).all()
        log_message(room, "system", f"Выдано {len(messages)} сообщений истории")
        return [
            {
                "id": m.id,
                "text": m.text,
                "room": m.room,
                "ts": m.created_at.isoformat(),
                "user": ses.get(User, m.user_id).username if m.user_id else "Anon",
            }
            for m in messages
        ]

# --- WebSocket ---
@app.websocket("/ws/{room}")
async def ws_endpoint(websocket: WebSocket, room: str):
    username: str = "Anon"
    await manager.connect(websocket, room, username)
    try:
        while True:
            data = await websocket.receive_json()
            username = (data.get("user") or "Anon").strip()[:32]
            text = (data.get("text") or "").strip()[:500]
            if not text:
                log_message(room, username, "Пропущено пустое сообщение")
                continue

            # --- Обработка команд ---
            if text.startswith("/"):
                await handle_command(websocket, text, username, room)
                continue

            with get_session() as ses:
                user = ses.exec(select(User).where(User.username == username)).first()
                if not user:
                    user = User(username=username)
                    ses.add(user)
                    ses.commit()
                    ses.refresh(user)
                    log_message(room, "system", f"Создан новый пользователь: {username}")

                message = Message(text=text, room=room, user_id=user.id)
                ses.add(message)
                ses.commit()
                ses.refresh(message)

                payload = {
                    "id": message.id,
                    "user": user.username,
                    "text": message.text,
                    "room": room,
                    "ts": message.created_at.isoformat(),
                }

            log_message(room, username, text)
            print(f"[DEBUG] Broadcast to {room}: {username} -> {text}")
            await manager.broadcast(room, payload)

    except WebSocketDisconnect:
        manager.disconnect(websocket, room)
        await manager.send_system_message(room, f"Пользователь {username} отключился")
    except Exception as e:
        log_message(room, "system", f"Exception: {e}")
        try:
            await websocket.send_json({"error": str(e)})
        except Exception:
            pass
        manager.disconnect(websocket, room)

# --- Обработка команд ---
async def handle_command(websocket: WebSocket, text: str, username: str, room: str):
    parts = text.split()
    command = parts[0].lower()

    if command == "/me":
        msg = f"{username} { ' '.join(parts[1:]) }"
        await manager.send_system_message(room, msg)

    elif command == "/private":
        if len(parts) < 3:
            await manager.send_private_message(websocket, "Использование: /private <user> <сообщение>", "system")
            return
        target_user = parts[1]
        msg_text = " ".join(parts[2:])
        target_ws = next((ws for ws, uname in manager.usernames.items() if uname == target_user), None)
        if target_ws:
            await manager.send_private_message(target_ws, msg_text, username)
            await manager.send_private_message(websocket, f"Ваше приватное сообщение отправлено {target_user}", "system")
        else:
            await manager.send_private_message(websocket, f"Пользователь {target_user} не найден", "system")

    elif command == "/list":
        users_in_room = [uname for ws, uname in manager.usernames.items() if ws in manager.rooms.get(room, set())]
        await manager.send_private_message(websocket, f"Пользователи в комнате: {', '.join(users_in_room)}", "system")

    else:
        await manager.send_private_message(websocket, f"Неизвестная команда: {command}", "system")
