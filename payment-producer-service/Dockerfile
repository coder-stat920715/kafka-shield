# Build the jar first: mvn -B -ntp -pl payment-producer-service -am package -DskipTests
FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 app
WORKDIR /app
COPY target/payment-producer-service-0.1.0-SNAPSHOT.jar app.jar
USER 10001
EXPOSE 8081
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
