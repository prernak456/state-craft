plugins {
    `java-library`
}

// common-lib is a plain library, not a runnable Spring Boot app.
tasks.named("bootJar") { enabled = false }
tasks.named<Jar>("jar") { enabled = true }

dependencies {
    api("com.fasterxml.jackson.core:jackson-databind")
    api("com.fasterxml.jackson.datatype:jackson-datatype-jsr310")
}
