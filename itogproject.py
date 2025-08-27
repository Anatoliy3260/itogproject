import requests
import concurrent.futures
import numpy as np
from typing import List, Dict, Any, Optional
import time
import os
import json
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, status, BackgroundTasks
from pydantic import BaseModel, Field
import aiohttp
import asyncio
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, ForeignKey, Text, func
from sqlalchemy.orm import declarative_base, sessionmaker, relationship
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker



@asynccontextmanager
async def lifespan(app: FastAPI):
    """Lifespan manager для обработки startup/shutdown событий"""

    try:
        await init_database()
        print("✓ FastAPI приложение запущено и готово к работе")
    except Exception as e:
        print(f"✗ Ошибка при запуске приложения: {e}")
    yield

    print("✓ Приложение завершает работу")



app = FastAPI(title="WB Sales API", version="1.0.0", lifespan=lifespan)



class WBDataLoader:
    """Класс для загрузки данных с WB сервиса"""

    BASE_URL = "https://analitika.woysa.club/images/panel/json/download/niches.php"

    def __init__(self):
        self.session = None

    async def __aenter__(self):
        self.session = aiohttp.ClientSession()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()

    def _get_params(self, category_id: int) -> Dict[str, Any]:
        """Параметры запроса для категории"""
        return {
            'skip': 3,
            'price_min': 0,
            'price_max': 1060225,
            'up_vy_min': 0,
            'up_vy_max': 108682515,
            'up_vy_pr_min': 0,
            'up_vy_pr_max': 2900,
            'sum_min': 1000,
            'sum_max': 82432725,
            'feedbacks_min': 0,
            'feedbacks_max': 32767,
            'trend': 'false',
            'sort': 'sum_sale',
            'sort_dir': -1,
            'id_cat': category_id
        }

    async def download_category_data(self, category_id: int) -> Optional[Dict]:
        """Загрузка данных по категории"""
        try:
            params = self._get_params(category_id)

            async with self.session.get(self.BASE_URL, params=params, timeout=30) as response:
                response.raise_for_status()
                data = await response.json()

                print(f"✓ Успешно загружена категория {category_id}")
                return {
                    'category_id': category_id,
                    'data': data,
                    'success': True,
                    'timestamp': datetime.utcnow()
                }

        except aiohttp.ClientError as e:
            print(f"✗ Ошибка сети для категории {category_id}: {e}")
            return {
                'category_id': category_id,
                'data': None,
                'error': f"Сетевая ошибка: {e}",
                'success': False,
                'timestamp': datetime.utcnow()
            }
        except Exception as e:
            print(f"✗ Ошибка для категории {category_id}: {e}")
            return {
                'category_id': category_id,
                'data': None,
                'error': f"Ошибка: {e}",
                'success': False,
                'timestamp': datetime.utcnow()
            }

    async def download_categories_async(self, category_ids: List[int]) -> List[Dict]:
        """Асинхронная загрузка нескольких категорий"""
        results = []

        async with self:
            tasks = [self.download_category_data(cat_id) for cat_id in category_ids]
            results = await asyncio.gather(*tasks)

        return results



Base = declarative_base()


class Category(Base):
    __tablename__ = 'categories'

    id = Column(Integer, primary_key=True)
    name = Column(String(100))
    external_id = Column(Integer, unique=True, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    products = relationship("Product", back_populates="category")
    sales = relationship("Sale", back_populates="category")


class Brand(Base):
    __tablename__ = 'brands'

    id = Column(Integer, primary_key=True)
    name = Column(String(100), unique=True, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

    products = relationship("Product", back_populates="brand")


class Seller(Base):
    __tablename__ = 'sellers'

    id = Column(Integer, primary_key=True)
    name = Column(String(100), nullable=False)
    external_id = Column(Integer, unique=True, nullable=False)
    store_name = Column(String(100))
    rating = Column(Float, default=0.0)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    products = relationship("Product", back_populates="seller")
    sales = relationship("Sale", back_populates="seller")


class Product(Base):
    __tablename__ = 'products'

    id = Column(Integer, primary_key=True)
    sku = Column(String(50), unique=True, nullable=False)
    name = Column(String(200))
    external_id = Column(Integer, unique=True, nullable=False)
    price = Column(Float, default=0.0)
    stock_quantity = Column(Integer, default=0)
    rating = Column(Float, default=0.0)


    category_id = Column(Integer, ForeignKey('categories.id'))
    brand_id = Column(Integer, ForeignKey('brands.id'))
    seller_id = Column(Integer, ForeignKey('sellers.id'))

    category = relationship("Category", back_populates="products")
    brand = relationship("Brand", back_populates="products")
    seller = relationship("Seller", back_populates="products")
    sales = relationship("Sale", back_populates="product")

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class Sale(Base):
    __tablename__ = 'sales'

    id = Column(Integer, primary_key=True)
    external_id = Column(Integer, unique=True, nullable=False)
    quantity = Column(Integer, default=0)
    total_amount = Column(Float, default=0.0)
    sale_date = Column(DateTime, default=datetime.utcnow)


    product_id = Column(Integer, ForeignKey('products.id'))
    category_id = Column(Integer, ForeignKey('categories.id'))
    seller_id = Column(Integer, ForeignKey('sellers.id'))

    product = relationship("Product", back_populates="sales")
    category = relationship("Category", back_populates="sales")
    seller = relationship("Seller", back_populates="sales")

    created_at = Column(DateTime, default=datetime.utcnow)



class AsyncDatabaseManager:
    """Менеджер асинхронной работы с БД"""

    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(AsyncDatabaseManager, cls).__new__(cls)
            cls._instance._initialize()
        return cls._instance

    def _initialize(self):
        self.connection_string = 'sqlite+aiosqlite:///wb_sales.db'
        self.engine = create_async_engine(self.connection_string, echo=False)
        self.async_session = async_sessionmaker(
            self.engine, expire_on_commit=False, class_=AsyncSession
        )

    async def create_tables(self):
        """Создание таблиц"""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        print("✓ Таблицы успешно созданы")

    async def save_category_data(self, category_data: Dict) -> bool:
        """Асинхронное сохранение данных категории"""
        if not category_data['success'] or not category_data['data']:
            return False

        try:
            async with self.async_session() as session:
                category_id = category_data['category_id']
                data = category_data['data']


                category = await session.get(Category, category_id)
                if not category:
                    category = Category(
                        id=category_id,
                        external_id=category_id,
                        name=f"Category {category_id}"
                    )
                    session.add(category)


                for item in data:
                    await self._process_product_item(session, item, category_id)

                await session.commit()
                print(f"✓ Данные категории {category_id} сохранены в БД")
                return True

        except Exception as e:
            print(f"✗ Ошибка при сохранении категории {category_data['category_id']}: {e}")
            return False

    async def _process_product_item(self, session, item: Dict, category_id: int):
        """Обработка отдельного товара"""
        try:

            sku = item.get('sku') or f"SKU_{item.get('id', 'unknown')}"
            seller_id = item.get('seller_id') or hash(item.get('seller_name', '')) % 1000000
            brand_name = item.get('brand') or 'Unknown Brand'


            brand = await session.execute(
                Brand.__table__.select().where(Brand.name == brand_name)
            )
            brand = brand.scalar()
            if not brand:
                brand = Brand(name=brand_name)
                session.add(brand)
                await session.flush()


            seller = await session.execute(
                Seller.__table__.select().where(Seller.external_id == seller_id)
            )
            seller = seller.scalar()
            if not seller:
                seller = Seller(
                    external_id=seller_id,
                    name=item.get('seller_name', f'Seller {seller_id}'),
                    store_name=item.get('store_name', ''),
                    rating=float(item.get('rating', 0))
                )
                session.add(seller)
                await session.flush()


            product = await session.execute(
                Product.__table__.select().where(Product.sku == sku)
            )
            product = product.scalar()
            if not product:
                product = Product(
                    sku=sku,
                    external_id=item.get('id', 0),
                    name=item.get('name', f'Product {sku}'),
                    price=float(item.get('price', 0)),
                    stock_quantity=int(item.get('quantity', 0)),
                    rating=float(item.get('rating', 0)),
                    category_id=category_id,
                    brand_id=brand.id,
                    seller_id=seller.id
                )
                session.add(product)
            else:
                product.price = float(item.get('price', 0))
                product.stock_quantity = int(item.get('quantity', 0))
                product.rating = float(item.get('rating', 0))

            await session.flush()


            sale = Sale(
                external_id=hash(f"{sku}_{datetime.utcnow().timestamp()}") % 1000000000,
                quantity=int(item.get('quantity_sold', 1)),
                total_amount=float(item.get('total_sales', 0)),
                product_id=product.id,
                category_id=category_id,
                seller_id=seller.id
            )
            session.add(sale)

        except Exception as e:
            print(f"Ошибка при обработке товара: {e}")



class CategoryResponse(BaseModel):
    category_id: int
    category_name: str
    total_products: int
    total_sales: int
    total_revenue: float
    products: List[Dict]


class SellerResponse(BaseModel):
    id: int
    name: str
    store_name: str
    rating: float
    total_products: int
    total_sales: int
    total_revenue: float


class ProductResponse(BaseModel):
    sku: str
    name: str
    price: float
    brand: str
    seller: str
    category: str
    rating: float
    stock_quantity: int


@app.get("/category/{category_id}", response_model=CategoryResponse, tags=["Categories"])
async def get_category_data(category_id: int):
    """04 - Возвращает данные по продажам указанной категории"""
    db_manager = AsyncDatabaseManager()

    try:
        async with db_manager.async_session() as session:

            category = await session.get(Category, category_id)
            if not category:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Категория с ID {category_id} не найдена"
                )


            sales_stats = await session.execute(
                func.count(Sale.id).label('total_sales'),
                func.sum(Sale.total_amount).label('total_revenue')
            ).filter(Sale.category_id == category_id).first()

            products_stats = await session.execute(
                func.count(Product.id).label('total_products')
            ).filter(Product.category_id == category_id).first()


            products_result = await session.execute(
                Product.__table__.select()
                .where(Product.category_id == category_id)
                .limit(100)
            )
            products = []

            for product in products_result:
                brand = await session.get(Brand, product.brand_id)
                seller = await session.get(Seller, product.seller_id)

                products.append({
                    'sku': product.sku,
                    'name': product.name,
                    'price': product.price,
                    'brand': brand.name if brand else 'Unknown',
                    'seller': seller.name if seller else 'Unknown',
                    'rating': product.rating,
                    'stock_quantity': product.stock_quantity
                })

            return CategoryResponse(
                category_id=category.id,
                category_name=category.name,
                total_products=products_stats[0] if products_stats else 0,
                total_sales=sales_stats[0] if sales_stats else 0,
                total_revenue=float(sales_stats[1] or 0) if sales_stats else 0,
                products=products
            )

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Ошибка при получении данных категории: {str(e)}"
        )



def parse_wb_data(raw_data: List[Dict]) -> Dict:
    """Разбор загруженных данных на сущности"""
    result = {
        'sellers': {},
        'stores': {},
        'brands': {},
        'skus': {},
        'sku_stats': {}
    }

    for category_data in raw_data:
        if not category_data['success'] or not category_data['data']:
            continue

        for item in category_data['data']:

            seller_id = item.get('seller_id')
            store_name = item.get('store_name')
            brand_name = item.get('brand')
            sku = item.get('sku')


            if seller_id:
                result['sellers'][seller_id] = {
                    'name': item.get('seller_name'),
                    'store': store_name,
                    'rating': item.get('rating')
                }


            if store_name:
                result['stores'][store_name] = result['stores'].get(store_name, 0) + 1


            if brand_name:
                result['brands'][brand_name] = result['brands'].get(brand_name, 0) + 1


            if sku:
                result['skus'][sku] = {
                    'name': item.get('name'),
                    'price': item.get('price'),
                    'brand': brand_name
                }

                result['sku_stats'][sku] = {
                    'quantity_sold': item.get('quantity_sold', 0),
                    'total_sales': item.get('total_sales', 0),
                    'rating': item.get('rating', 0)
                }

    return result



@app.get("/sellers/", response_model=List[SellerResponse], tags=["Sellers"])
async def get_all_sellers():
    """A | Возвращает список всех продавцов"""
    db_manager = AsyncDatabaseManager()

    try:
        async with db_manager.async_session() as session:
            sellers_result = await session.execute(Seller.__table__.select())
            sellers = []

            for seller in sellers_result:
                # Статистика продавца
                sales_stats = await session.execute(
                    func.count(Sale.id).label('total_sales'),
                    func.sum(Sale.total_amount).label('total_revenue')
                ).filter(Sale.seller_id == seller.id).first()

                products_stats = await session.execute(
                    func.count(Product.id).label('total_products')
                ).filter(Product.seller_id == seller.id).first()

                sellers.append({
                    'id': seller.id,
                    'name': seller.name,
                    'store_name': seller.store_name,
                    'rating': seller.rating,
                    'total_products': products_stats[0] if products_stats else 0,
                    'total_sales': sales_stats[0] if sales_stats else 0,
                    'total_revenue': float(sales_stats[1] or 0) if sales_stats else 0
                })

            return sellers

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Ошибка при получении продавцов: {str(e)}"
        )


@app.get("/sellers/{seller_id}", response_model=Dict, tags=["Sellers"])
async def get_seller_sales(seller_id: int):
    """B | Возвращает все продажи продавца"""
    db_manager = AsyncDatabaseManager()

    try:
        async with db_manager.async_session() as session:
            seller = await session.get(Seller, seller_id)
            if not seller:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Продавец с ID {seller_id} не найден"
                )


            sales_result = await session.execute(
                Sale.__table__.select()
                .where(Sale.seller_id == seller_id)
                .order_by(Sale.sale_date.desc())
                .limit(100)
            )

            sales = []
            for sale in sales_result:
                product = await session.get(Product, sale.product_id)
                category = await session.get(Category, sale.category_id)

                sales.append({
                    'sale_id': sale.id,
                    'product_sku': product.sku if product else 'Unknown',
                    'product_name': product.name if product else 'Unknown',
                    'category': category.name if category else 'Unknown',
                    'quantity': sale.quantity,
                    'total_amount': sale.total_amount,
                    'sale_date': sale.sale_date
                })

            return {
                'seller': {
                    'id': seller.id,
                    'name': seller.name,
                    'store_name': seller.store_name,
                    'rating': seller.rating
                },
                'sales': sales,
                'total_sales': len(sales)
            }

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Ошибка при получении продаж продавца: {str(e)}"
        )


@app.get("/products/", response_model=List[ProductResponse], tags=["Products"])
async def get_all_products():
    """C | Возвращает все SKU которые есть в базе"""
    db_manager = AsyncDatabaseManager()

    try:
        async with db_manager.async_session() as session:
            products_result = await session.execute(
                Product.__table__.select()
                .order_by(Product.created_at.desc())
                .limit(200)
            )

            products = []
            for product in products_result:
                brand = await session.get(Brand, product.brand_id)
                seller = await session.get(Seller, product.seller_id)
                category = await session.get(Category, product.category_id)

                products.append({
                    'sku': product.sku,
                    'name': product.name,
                    'price': product.price,
                    'brand': brand.name if brand else 'Unknown',
                    'seller': seller.name if seller else 'Unknown',
                    'category': category.name if category else 'Unknown',
                    'rating': product.rating,
                    'stock_quantity': product.stock_quantity
                })

            return products

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Ошибка при получении товаров: {str(e)}"
        )



async def init_database():
    """Инициализация базы данных"""
    db_manager = AsyncDatabaseManager()
    await db_manager.create_tables()


    async with db_manager.async_session() as session:
        # Проверяем, есть ли уже данные
        existing_categories = await session.execute(func.count(Category.id))
        if existing_categories.scalar() == 0:
            # Создаем тестовые категории
            for i in range(1, 6):
                category = Category(
                    id=i,
                    external_id=i,
                    name=f"Test Category {i}"
                )
                session.add(category)
            await session.commit()
            print("✓ Тестовые категории созданы")


@app.post("/load-category/{category_id}", tags=["Data Loading"])
async def load_category_data(category_id: int, background_tasks: BackgroundTasks):
    """Загрузка данных категории"""
    background_tasks.add_task(_load_and_save_category, category_id)
    return {"message": f"Загрузка категории {category_id} запущена в фоне"}


async def _load_and_save_category(category_id: int):
    """Фоновая задача загрузки и сохранения данных"""
    loader = WBDataLoader()
    db_manager = AsyncDatabaseManager()

    try:

        results = await loader.download_categories_async([category_id])


        for result in results:
            if result['success']:
                await db_manager.save_category_data(result)

    except Exception as e:
        print(f"Ошибка при загрузке категории {category_id}: {e}")



@app.get("/", tags=["Root"])
async def read_root():
    return {
        "message": "WB Sales API",
        "version": "1.0.0",
        "endpoints": {
            "categories": {
                "get_category": "/category/{category_id}",
                "load_category": "/load-category/{category_id}"
            },
            "sellers": {
                "get_all": "/sellers/",
                "get_seller": "/sellers/{seller_id}"
            },
            "products": {
                "get_all": "/products/"
            }
        }
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)