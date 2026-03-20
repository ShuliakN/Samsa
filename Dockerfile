FROM eclipse-temurin:21-jre
WORKDIR /app

COPY samsa-server/build/libs/samsa-server-*-SNAPSHOT.jar app.jar

EXPOSE 6565

ENTRYPOINT ["java", "-jar", "app.jar"]
