
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from libs.common.config import settings


def get_mysql_engine() -> Engine:
    url = (
        f"mysql+pymysql://{settings.mysql_user}:{settings.mysql_password}"
        f"@{settings.mysql_host}:{settings.mysql_port}/{settings.mysql_db}"
    )
    # return create_engine(url, pool_pre_ping=True)
    e = create_engine(url, pool_pre_ping=True)
    print(e)

get_mysql_engine()
