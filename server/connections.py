# server/connections.py
from typing import Dict, Set
from fastapi import WebSocket
import logging

logger = logging.getLogger("chat_manager")
logger.setLevel(logging.INFO)
file_handler = logging.FileHandler("chat_manager.log")
formatter = logging.Formatter('%(asctime)s - %(room)s - %(user)s: %(message)s')
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

def log_message(room, user, message):
    extra = {"room": room, "user": user}
    logger.info(message, extra=extra)

class ConnectionManager:
    def __init__(self):
        self.rooms: Dict[str, Set[WebSocket]] = {"room1": set(), "room2": set(), "room3": set()}

    async def connect(self, websocket: WebSocket, room: str):
        await websocket.accept()
        if room not in self.rooms:
            self.rooms[room] = set()
        self.rooms[room].add(websocket)
        log_message(room, "system", f"New connection: {websocket.client}")

    def disconnect(self, websocket: WebSocket, room: str):
        if room in self.rooms:
            self.rooms[room].discard(websocket)
            log_message(room, "system", f"Disconnected: {websocket.client}")
            if not self.rooms[room]:
                del self.rooms[room]

    async def broadcast(self, room: str, message: dict):
        for ws in list(self.rooms.get(room, [])):
            try:
                await ws.send_json(message)
            except Exception:
                self.disconnect(ws, room)

manager = ConnectionManager()
