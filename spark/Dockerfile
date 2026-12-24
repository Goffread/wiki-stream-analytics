# Образ batch-задачи на Spark. Сборка из корня репозитория: docker compose build spark
FROM apache/spark:4.3.0-python3

USER root

# Чтение S3 (протокол s3a://) не входит в Spark: нужен модуль hadoop-aws той же версии,
# что Hadoop внутри образа (3.5.0), и AWS SDK v2 той версии, с которой он собран (2.35.4).
# bundle — весь SDK одним файлом (~690 МБ): тяжело, но это официально поддерживаемый вариант.
# Контрольные суммы SHA-1 опубликованы Maven Central: подмена файла остановит сборку.
ARG MAVEN=https://repo1.maven.org/maven2
ADD ${MAVEN}/org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar \
    ${MAVEN}/software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar \
    ${MAVEN}/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar \
    /opt/spark/jars/
RUN cd /opt/spark/jars \
 && printf '%s\n' \
    "9e594525d264c0db653c7f68da98b245f7d61ea5  hadoop-aws-3.5.0.jar" \
    "7252265e3970b214708e68a8b74a8fa8c875af1e  bundle-2.35.4.jar" \
    "6c9bd0f6c440c9a78e82d272f5f0252d942419f6  analyticsaccelerator-s3-1.3.1.jar" \
    | sha1sum -c - \
 && chmod 644 hadoop-aws-3.5.0.jar bundle-2.35.4.jar analyticsaccelerator-s3-1.3.1.jar

COPY spark/requirements.txt /opt/app/requirements.txt
RUN pip3 install --no-cache-dir --disable-pip-version-check -r /opt/app/requirements.txt

COPY spark/daily_stats.py /opt/app/daily_stats.py

USER spark
ENV PYTHONUNBUFFERED=1

# local mode: Spark целиком в этом контейнере, 4 потока из 8 ядер ноутбука.
# heap 1536m при лимите контейнера 2560m: остальное — память JVM вне heap и процесс Python.
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "1536m", "--conf", "spark.log.level=WARN", "/opt/app/daily_stats.py"]
