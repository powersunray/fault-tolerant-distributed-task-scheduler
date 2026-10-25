FROM eclipse-temurin:21-jre

WORKDIR /app

COPY worker/target/worker-1.0-SNAPSHOT.jar app.jar

ENTRYPOINT ["java", "-jar", "app.jar"]
