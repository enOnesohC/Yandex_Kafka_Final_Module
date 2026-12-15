FROM confluentinc/cp-kafka-connect:7.7.1

# Копируем JAR-файлы из контекста сборки (папки kafka-connect) внутрь образа
# Используем директорию, которую добавим в CONNECT_PLUGIN_PATH
COPY kafka-connect-jdbc-*.jar /usr/share/java/kafka-connect-jdbc/
COPY postgresql-*.jar /usr/share/java/kafka-connect-jdbc/

# Переопределяем CONNECT_PLUGIN_PATH, чтобы включить нашу папку с плагинами
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/java/kafka-connect-jdbc,/etc/kafka-connect/jars"