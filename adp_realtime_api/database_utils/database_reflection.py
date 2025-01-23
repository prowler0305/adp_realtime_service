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

    def __str__(self):
        str_return = "DetectedResults("
        b_first = ""
        for k, v in self.__dict__.items():
            if not k.startswith("_"):
                str_return += f"{b_first}{k}={v}"
                b_first = ", "
        str_return += ")"
        return str_return


class BaselineResults(Base):
    """
    Reflects the table that holds the Baseline data.
    """
    __tablename__ = "baseline_results"
    __table_args__ = table_args_dict
    __table__ = Table(__tablename__, Base.metadata, **__table_args__)

    def __str__(self):
        str_return = "BaselineResults("
        b_first = ""
        for k, v in self.__dict__.items():
            if not k.startswith("_"):
                str_return += f"{b_first}{k}={v}"
                b_first = ", "
        str_return += ")"
        return str_return
