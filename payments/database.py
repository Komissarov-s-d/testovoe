from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from payments.settings import DatabaseSettings

engine = create_async_engine(
    DatabaseSettings().database_url, pool_pre_ping=True, hide_parameters=True
)
sessions = async_sessionmaker(engine, expire_on_commit=False)
