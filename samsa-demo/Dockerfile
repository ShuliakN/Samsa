FROM eclipse-temurin:21-jre
WORKDIR /app

COPY samsa-demo/build/libs/samsa-demo-*-SNAPSHOT.jar app.jar

EXPOSE 8080

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "app.jar"]
