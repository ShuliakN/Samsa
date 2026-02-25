FROM eclipse-temurin:21-jdk AS build
WORKDIR /app

COPY gradle/ gradle/
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY samsa-core/ samsa-core/
COPY samsa-proto/ samsa-proto/
COPY samsa-server/ samsa-server/

RUN ./gradlew :samsa-server:bootJar --no-daemon -x test

FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=build /app/samsa-server/build/libs/samsa-server-*-SNAPSHOT.jar app.jar

EXPOSE 6565

ENTRYPOINT ["java", "-jar", "app.jar"]
