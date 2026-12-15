# Инструкция по проверке

## Описание проекта

Данный проект - финальное задание по курсу «Apache Kafka для разработки и архитектуры»

Используемые контейнеры:

- kafka: кластер kafka из трёх брокеров 
- ui kafka: интерфейс для взаимодействия с брокерами kafka
- schema-registry: контейнер со схемами сообщений
- postgres: бд PostgreSQL
- recomendation-service: сервис создания рекомендаций
- filter-service: сервис фильтрации продуктов
- kafka_init: создание топиков в брокерах
- connector-registrator: регистрация коннекторов в брокерах
- kafka-connect: контейнер с коннекторами kafka
- mirrormaker: контейнер с дублированием кластера
- grafana: контейнер с grafana
- prometheus: контейнер с prometheus
- loki: контейнер с loki
- jmx: контейнеры со сбором метрик


## Шаг 1.
Проверьте, установлен ли Docker на вашем компьютере. Если нет, скачайте и установите его с официального сайта Docker.
Проверьте, что Docker работает, выполнив команду в терминале:

docker --version 
Ожидаемый вывод: версия установленного Docker.

Создать папку в корне проекта: confluent-hub-components

Скачать файлы с адресов:
https://mvnrepository.com/artifact/org.apache.kafka/connect-file/3.9.0
https://www.confluent.io/hub/confluentinc/kafka-connect-jdbc
https://debezium.io/documentation/reference/stable/install.html

распаковать их в папку confluent-hub-components

## Шаг 2.

В терминале перейдите в папку, в которой будет располагаться тестовый проект
Выполнить команду:
*git clone https://github.com/enOnesohC/Yandex_Kafka_Final_Module.git*

Ожидаемый результат: устанавливается тестовое окружение в папку

## Шаг 3.

Запустите окружение, выполнив в корне проекта команду 
*docker compose up -d*

## Шаг 4.

Выполните запуск модуля Main.py
Этот запуск выполняет отправку 10 сообщений в топик products. Сообщения парсятся из файла data.txt,
который содержит в себе 10 продуктов перечисленных через ;

Этот топик читает коннектор, который проверяет отправленные продукты на чёрный список, из файла StreamReader/badProducts.txt
Если совпадений нет, сообщение публикуется в топик filtered_products.

Содержимым файла badProducts.txt можно управлять с помощью команд:

*python ./LeadListProducts.py read_products*
*python ./LeadListProducts.py add_product --product*
*python ./LeadListProducts.py write_products --products* 
*python ./LeadListProducts.py delete_product --product*

Проверка: 
необходимо перейти по адресу http://127.0.0.1:18080 в кластер, и удостовериться:
- в топике products 10 сообщений
- в топике filtered_products 8 сообщений

К топику filtered_products подключён коннектор, который проверяет сообщения и выполняет отправку сообщений в БД Postgresql, в таблицу products.

Проверка:
- необходимо зайти в БД postgres и вывести список продуктов, должно быть 8 строк
*docker exec -it postgres psql -h 127.0.0.1 -U postgres-user -d shop*
*select * from products;*

## Шаг 5.

Проверка формирования рекомендаций:

*python ClientAPI.py get_recomendations --value nameUser*

Рекомендаций не должно быть, вернётся пустой список, так как это новый пользователь и для него нет информации. 
Для появления рекомендаций необходимо выполнить поиск продукта в системе, для этого необходимо выполнить команду:

*python ClientAPI.py find_product --user "nameUser" --product 'Пылесос вертикальный AirClean X2'*

Это сообщение выполнит поиск в БД и вернёт результат с найденным продуктом. Перед поиском в БД произойдёт отправка сообщения
в брокер, что конкретный пользователь искал товар, запись про это попадёт в топик find_product

К этому топику подключён коннектор, который проверяет сообщения и выполняет отправку сообщений в БД Postgresql, в таблицу recomends.

*docker exec -it postgres psql -h 127.0.0.1 -U postgres-user -d shop*
*select * from recomends;*

Если после этого ещё раз выполнить команду по получению рекомендаций, то должно появиться 2 товара,
так как эти товары имеют общий тег "бытовая техника"

*python ClientAPI.py get_recomendations --value nameUser*

## Шаг 6.

Перейти по адресу: http://localhost:9090/targets?search=

Ожидаемый результат: все targets имеют статус "UP"

Перейти по адресу: http://localhost:3001/
Зайти в grafana c использованием логина "admin" и пароля "kafka"
Вывести Dashboard Kafka Cluster / Global HealthCheck

Ожидаемый результат: должны быть активны параметры Dashboard
