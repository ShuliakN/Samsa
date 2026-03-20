package ua.shuliak.samsa.demo

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication

@SpringBootApplication
class SamsaDemoApplication

fun main(args: Array<String>) {
    runApplication<SamsaDemoApplication>(*args)
}
