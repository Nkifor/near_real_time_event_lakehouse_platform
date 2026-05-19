plugins {
    kotlin("jvm") version "2.1.20"
    application
}

group = "com.relp"
version = "0.1.0"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

application {
    mainClass.set("MainKt")
}

dependencies {
    implementation(kotlin("stdlib"))

    implementation("org.apache.kafka:kafka-streams:4.1.2")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.2")
    implementation("org.slf4j:slf4j-simple:2.0.16")

    testImplementation(kotlin("test"))
}

tasks.test {
    useJUnitPlatform()
}