plugins {
    kotlin("plugin.spring") version "2.2.21"
    id("org.springframework.boot") version "4.0.3"
    id("io.spring.dependency-management") version "1.1.7"
}

dependencies {
    implementation(project(":samsa-core"))
    implementation(project(":samsa-proto"))
    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    implementation("io.grpc:grpc-netty-shaded:1.79.0")
    implementation("io.projectreactor:reactor-core:3.8.3")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
    testImplementation("io.grpc:grpc-testing:1.79.0")
    testImplementation("io.grpc:grpc-inprocess:1.79.0")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val imageName = "samsa-server"
val imageTag = project.version.toString()

tasks.register<Exec>("dockerBuild") {
    group = "docker"
    description = "Build Docker image for samsa-server"
    dependsOn("bootJar")
    workingDir(rootProject.projectDir)
    commandLine("docker", "build", "-t", "$imageName:$imageTag", "-t", "$imageName:latest", ".")
}
