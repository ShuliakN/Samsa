package ua.shuliak.samsa.server

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class SamsaServerApplication

fun main(args: Array<String>) {
    runApplication<SamsaServerApplication>(*args)
}
