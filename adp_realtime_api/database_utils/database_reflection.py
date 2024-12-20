from sqlalchemy import Table
from sqlalchemy.orm import declarative_base

from adp_realtime_api import db

Base = declarative_base()
Base.metadata.reflect(db.engine)

table_args_dict = dict(autoload_with=db.engine)


class DetectedResults(Base):
    """
    Reflects the table that holds the Baseline data.
    """
    __tablename__ = "detected_results"
    __table_args__ = table_args_dict
    __table__ = Table(__tablename__, Base.metadata, **__table_args__)


class BaselineResults(Base):
    """
    Reflects the table that holds the Baseline data.
    """
    __tablename__ = "baseline_results"
    __table_args__ = table_args_dict
    __table__ = Table(__tablename__, Base.metadata, **__table_args__)

