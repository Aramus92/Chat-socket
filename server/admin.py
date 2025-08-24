from fastapi import APIRouter
from .connections import manager  # Импортируем из connections.py

router = APIRouter(prefix="/admin")

@router.get("/rooms")
async def get_rooms_info():
    """
    Возвращает список комнат и количество подключённых клиентов в каждой комнате
    """
    return {room: len(ws_set) for room, ws_set in manager.rooms.items()}
