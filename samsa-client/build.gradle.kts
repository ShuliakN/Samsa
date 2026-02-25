plugins {
    `java-library`
}

dependencies {
    api(project(":samsa-proto"))

    implementation("io.grpc:grpc-netty-shaded:1.79.0")
    implementation("org.slf4j:slf4j-api:2.0.16")

    testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
    testImplementation("io.grpc:grpc-testing:1.79.0")
    testImplementation("io.grpc:grpc-inprocess:1.79.0")
    testImplementation(project(":samsa-core"))
    testImplementation(project(":samsa-server")) {
        exclude(group = "org.springframework.boot")
        exclude(group = "org.springframework")
    }
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.slf4j:slf4j-simple:2.0.16")
}
