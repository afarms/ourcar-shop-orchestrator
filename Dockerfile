# syntax=docker/dockerfile:1
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package

FROM eclipse-temurin:21-jre-alpine AS runtime
WORKDIR /app
USER 10001:10001
EXPOSE 8083
ENTRYPOINT ["java", "-jar", "/app/app.jar"]

FROM runtime AS verified
COPY verified/ourcar-shop-orchestrator-*.jar /app/app.jar

FROM runtime
COPY --from=build /build/target/ourcar-shop-orchestrator-*.jar /app/app.jar
