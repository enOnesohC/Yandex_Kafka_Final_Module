import argparse
import os
import sys

FILE_PATH = "badProducts.txt"
SEPARATOR = ";"


def read_products() -> list[str]:
    """Читает товары из файла. Возвращает список наименований."""
    if not os.path.exists(FILE_PATH):
        return []

    with open(FILE_PATH, "r", encoding="utf-8") as f:
        content = f.read().strip()

    if not content:
        return []

    # Убираем пустые элементы, если есть лишние точки с запятой
    return [p.strip() for p in content.split(SEPARATOR) if p.strip()]


def write_products(products: list[str]) -> None:
    """Записывает список товаров в файл."""
    with open(FILE_PATH, "w", encoding="utf-8") as f:
        f.write(SEPARATOR.join(products))


def add_product(product: str) -> None:
    products = read_products()

    if product in products:
        print(f"Продукт уже есть в списке: {product}")
        return

    products.append(product)
    write_products(products)
    print(f"Добавлен продукт: {product}")
    print(f"Текущий список: {SEPARATOR.join(products)}")


def delete_product(product: str) -> None:
    products = read_products()

    if product not in products:
        print(f"Продукт не найден: {product}")
        sys.exit(1)

    products.remove(product)
    write_products(products)
    print(f"Удалён продукт: {product}")
    print(f"Текущий список: {SEPARATOR.join(products)}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Управление списком продуктов в list.txt"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # add_product
    add_parser = subparsers.add_parser("add_product", help="Добавить продукт")
    add_parser.add_argument("--product", required=True, help="Наименование продукта")

    # delete_product
    del_parser = subparsers.add_parser("delete_product", help="Удалить продукт")
    del_parser.add_argument("--product", required=True, help="Наименование продукта")

    args = parser.parse_args()

    if args.command == "add_product":
        add_product(args.product)
    elif args.command == "delete_product":
        delete_product(args.product)


if __name__ == "__main__":
    main()