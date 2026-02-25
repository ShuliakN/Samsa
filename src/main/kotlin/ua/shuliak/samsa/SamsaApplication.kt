package ua.shuliak.samsa

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class SamsaApplication

fun main(args: Array<String>) {
    runApplication<SamsaApplication>(*args)
}
