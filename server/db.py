from sqlmodel import SQLModel, create_engine, Session

DATABASE_URL = "sqlite:///chat.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})

def init_db():
    from .models import User, Message
    SQLModel.metadata.create_all(engine)

def get_session():
    return Session(engine)
