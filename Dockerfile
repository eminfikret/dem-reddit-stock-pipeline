FROM astrocrpublic.azurecr.io/runtime:3.1-1

USER root

RUN apt update && \
    apt-get install -y openjdk-17-jdk ant zip && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${PATH}:${JAVA_HOME}/bin"

USER astro