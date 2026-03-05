from sqlalchemy import Column, String, Integer, DateTime, Boolean, Index, Enum, ForeignKey, func
from sqlalchemy.orm import declarative_base, relationship

Base = declarative_base()

class TagDB(Base):
    __tablename__ = "tags"

    tag_id = Column(String, primary_key=True)
    wagon_id = Column(String, nullable=True)
    last_seen = Column(DateTime, default=func.now())
    last_reader = Column(String, ForeignKey("rfid_reader_config.reader_id"), nullable=True)
    status = Column(Enum("present", "absent", "unknown", name="tag_status_enum"), default="unknown")
    last_rssi = Column(Integer, nullable=True)
    location = Column(String, nullable=True)

    reader = relationship("ReaderConfigDB", back_populates="tags")

    __table_args__ = (
        Index("idx_tag_wagon", "wagon_id"),
        Index("idx_tag_status", "status"),
    )


class ReaderConfigDB(Base):
    __tablename__ = "rfid_reader_config"

    reader_id = Column(String, primary_key=True)
    zone = Column(String, nullable=True)
    description = Column(String, nullable=True)
    enabled = Column(Boolean, default=True)
    rssi_threshold = Column(Integer, default=-70)

    tags = relationship("TagDB", back_populates="reader")

    __table_args__ = (
        Index("idx_reader_conf_id", "reader_id"),
    )