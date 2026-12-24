"""Create the tables and topics. Run once before the services: python -m app.setup"""

from app import models  # noqa: F401  (registers the tables)
from app.database import Base, engine
from app.messaging import create_topics

if __name__ == "__main__":
    Base.metadata.create_all(bind=engine)
    create_topics()
    print("Tables and topics are ready")
