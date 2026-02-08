
# ---------------------------
#  Build Maven
# ---------------------------
FROM maven:3.9.2-eclipse-temurin-17 AS build

LABEL authors="Alex"
WORKDIR /app

# Copier le pom et télécharger les dépendances (couche cachée si pas modifiée)
COPY pom.xml .
RUN mvn dependency:go-offline

# Copier le code source et build le jar
COPY src ./src
RUN mvn clean package -DskipTests

# ---------------------------
#  Image Spark + JAR
# ---------------------------
FROM apache/spark:4.0.1

USER root
WORKDIR /app

# Copier le JAR depuis le build Maven
COPY --from=build /app/target/streamcarthago-0.0.1-SNAPSHOT.jar app.jar

# Créer le dossier de checkpoint Spark
RUN mkdir -p /tmp/spark-checkpoints && chmod -R 777 /tmp/spark-checkpoints

# Variables par défaut (peuvent être surchargées)
ENV JAVA_OPTS=""
ENV SPRING_PROFILES_ACTIVE=docker
ENV HADOOP_HOME="/usr/local/hadoop"
ENV hadoop.home.dir="/usr/local/hadoop"

# Entrypoint
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar app.jar"]
