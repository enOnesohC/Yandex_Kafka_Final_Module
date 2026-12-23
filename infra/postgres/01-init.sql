DROP TABLE IF EXISTS products;
DROP TABLE IF EXISTS recomends;
DROP TABLE IF EXISTS bad_products;

CREATE TABLE products (
    -- Идентификаторы
    product_id        TEXT          NOT NULL PRIMARY KEY,
    sku               TEXT,
    store_id          TEXT,

    -- Основные атрибуты
    name              TEXT          NOT NULL,
    description       TEXT,
    category          TEXT,
    brand             TEXT,

    -- Цена (из вложенного объекта price)
    price_amount      NUMERIC(12, 2),
    price_currency    VARCHAR(3),

    -- Остатки (из вложенного объекта stock)
    stock_available   INTEGER       NOT NULL DEFAULT 0,
    stock_reserved    INTEGER       NOT NULL DEFAULT 0,

    -- Массивы и вложенные структуры
    tags              TEXT,
    images            TEXT,        -- массив объектов {url, alt}
    specifications    TEXT,        -- произвольные характеристики

    -- Служебные поля
    "index"           TEXT          DEFAULT 'products',
    created_at        TEXT,
    updated_at        TEXT

);

CREATE TABLE bad_products (
    id          BIGSERIAL     PRIMARY KEY,
    product_id  TEXT          NOT NULL
);

INSERT INTO bad_products (product_id)
VALUES
    ('34567'),
    ('45678');