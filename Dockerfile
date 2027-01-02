# Builds with Maven and upstream jars (pom.xml), including the checked-in gen/ sources.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml ./
COPY gen ./gen
COPY src/main ./src/main
RUN mvn -B -ntp -Dmaven.test.skip=true package \
    org.apache.maven.plugins:maven-dependency-plugin:3.6.1:copy-dependencies \
    -DincludeScope=runtime -DoutputDirectory=/src/target/lib

FROM eclipse-temurin:21-jre
RUN useradd --system --no-create-home lazarus
WORKDIR /app
COPY --from=build /src/target/lib ./lib
COPY --from=build /src/target/classes ./classes
USER lazarus
EXPOSE 7233 9464
ENTRYPOINT ["java", "-cp", "/app/classes:/app/lib/*", "dev.lazarus.cli.ServerMain"]
