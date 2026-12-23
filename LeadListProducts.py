import argparse
import os
import sys

import psycopg


PG_CONNINFO = os.getenv(
    "PG_CONNINFO",
    "host=localhost port=5432 dbname=shop user=postgres-user password=postgres-pw",
)


def _connect():
    return psycopg.connect(PG_CONNINFO)


def read_bad_products() -> list[str]:
    """Возвращает все product_id из таблицы bad_products (по порядку id)."""
    try:
        with _connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT product_id FROM bad_products ORDER BY id")
                return [row[0] for row in cur.fetchall()]
    except psycopg.Error as e:
        print(f"Ошибка подключения к БД: {e}")
        return []


def add_product(product_id: str) -> None:
    """Добавляет product_id в bad_products, если его ещё нет."""
    try:
        with _connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM bad_products WHERE product_id = %s",
                    (product_id,),
                )
                if cur.fetchone():
                    print(f"Продукт уже есть в списке: {product_id}")
                    return
                cur.execute(
                    "INSERT INTO bad_products (product_id) VALUES (%s)",
                    (product_id,),
                )
            conn.commit()
    except psycopg.Error as e:
        print(f"Ошибка БД: {e}")
        sys.exit(1)

    print(f"Добавлен продукт: {product_id}")
    current = read_bad_products()
    print(f"Текущий список ({len(current)}): {', '.join(current)}")


def delete_product(product_id: str) -> None:
    """Удаляет product_id из bad_products (все совпадения)."""
    try:
        with _connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM bad_products WHERE product_id = %s RETURNING id",
                    (product_id,),
                )
                deleted = cur.fetchall()
            conn.commit()
    except psycopg.Error as e:
        print(f"Ошибка БД: {e}")
        sys.exit(1)

    if not deleted:
        print(f"Продукт не найден: {product_id}")
        sys.exit(1)

    print(f"Удалён продукт: {product_id} (строк: {len(deleted)})")
    current = read_bad_products()
    print(f"Текущий список ({len(current)}): {', '.join(current)}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Управление списком заблокированных product_id в таблице bad_products"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # read_products
    subparsers.add_parser(
        "read_products",
        help="Показать все product_id из bad_products",
    )

    # add_product
    add_parser = subparsers.add_parser("add_product", help="Добавить product_id")
    add_parser.add_argument(
        "--product",
        required=True,
        help="product_id товара (то, что хранится в products.product_id / bad_products.product_id)",
    )

    # delete_product
    del_parser = subparsers.add_parser("delete_product", help="Удалить product_id")
    del_parser.add_argument(
        "--product",
        required=True,
        help="product_id товара",
    )

    args = parser.parse_args()

    if args.command == "read_products":
        products = read_bad_products()
        if not products:
            print("Список пуст")
        else:
            print(f"Заблокированные product_id ({len(products)}):")
            for pid in products:
                print(f"  - {pid}")
    elif args.command == "add_product":
        add_product(args.product)
    elif args.command == "delete_product":
        delete_product(args.product)


if __name__ == "__main__":
    main()