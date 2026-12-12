FROM liliasfaxi/hadoop-cluster@sha256:a8a069425bf257df58eaa046d9aea11a720a424d295677fe5f67ff4842e36f5b

# Profil mémoire 10 Go : YARN 2 x 2048 Mo, conteneurs Spark réduits, heaps
# des démons Hadoop plafonnés. Voir infra/hadoop/conf/*.
COPY infra/hadoop/conf/yarn-site.xml          /usr/local/hadoop/etc/hadoop/yarn-site.xml
COPY infra/hadoop/conf/capacity-scheduler.xml /usr/local/hadoop/etc/hadoop/capacity-scheduler.xml
COPY infra/hadoop/conf/workers                /usr/local/hadoop/etc/hadoop/workers
COPY infra/hadoop/conf/spark-defaults.conf    /usr/local/spark/conf/spark-defaults.conf
COPY infra/hadoop/conf/hadoop-env-10gb.sh     /tmp/hadoop-env-10gb.sh
RUN cat /tmp/hadoop-env-10gb.sh >> /usr/local/hadoop/etc/hadoop/hadoop-env.sh \
    && rm /tmp/hadoop-env-10gb.sh

COPY infra/hadoop/master-start.sh /usr/local/bin/master-start.sh
COPY infra/hadoop/worker-start.sh /usr/local/bin/worker-start.sh
RUN chmod +x /usr/local/bin/master-start.sh /usr/local/bin/worker-start.sh

CMD ["/usr/local/bin/worker-start.sh"]
