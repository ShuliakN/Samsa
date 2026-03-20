plugins {
    kotlin("plugin.spring") version "2.2.21"
    id("org.springframework.boot") version "4.0.3"
    id("io.spring.dependency-management") version "1.1.7"
}

dependencies {
    implementation(project(":samsa-kafka"))
    implementation("org.springframework.boot:spring-boot-starter-webflux")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation("org.jetbrains.kotlin:kotlin-reflect")
}

val imageName = "samsa-demo"
val imageTag = project.version.toString()

tasks.register<Exec>("dockerBuild") {
    group = "docker"
    description = "Build Docker image for samsa-demo"
    dependsOn("bootJar")
    workingDir(rootProject.projectDir)
    commandLine("docker", "build", "-f", "samsa-demo/Dockerfile", "-t", "$imageName:$imageTag", "-t", "$imageName:latest", ".")
}
