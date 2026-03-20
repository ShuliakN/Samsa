FROM eclipse-temurin:21-jdk AS build
WORKDIR /app

COPY gradle/ gradle/
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY samsa-core/ samsa-core/
COPY samsa-proto/ samsa-proto/
COPY samsa-client/ samsa-client/
COPY samsa-kafka/ samsa-kafka/
COPY samsa-demo/ samsa-demo/

RUN ./gradlew :samsa-demo:bootJar --no-daemon -x test

FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=build /app/samsa-demo/build/libs/samsa-demo-*-SNAPSHOT.jar app.jar

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "app.jar"]
